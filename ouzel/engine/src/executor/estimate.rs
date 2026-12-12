//! What a call is estimated to cost before the provider counts it, and how long a retry waits.

use super::*;

/// The input of `request` estimated without the provider: four characters to a token for text,
/// 32 tokens a second for audio.
pub(super) fn estimate_tokens(
    request: &ModelRequest,
    audio: Option<&AudioInput>,
) -> crate::model::TokenCount {
    let mut characters =
        request.system_instruction.len() + request.response_schema.to_string().len();
    let mut audio_tokens = 0u64;
    for part in &request.parts {
        match part {
            ModelPart::Text(text) => characters += text.len(),
            ModelPart::Audio { .. } => {
                let seconds = audio.map_or(0.0, |a| {
                    a.duration_seconds
                        .unwrap_or(a.bytes as f64 / FALLBACK_AUDIO_BYTES_PER_SECOND)
                });
                audio_tokens += (seconds * AUDIO_TOKENS_PER_SECOND).ceil() as u64;
            }
        }
    }
    let text_tokens = (characters as u64).div_ceil(CHARS_PER_TOKEN);
    crate::model::TokenCount {
        total_tokens: text_tokens + audio_tokens,
        audio_tokens,
    }
}

pub(super) fn item_seed(task: &Task, exec: &Executor) -> String {
    format!("{}#{}", task.item, exec.plans[task.plan].operation.name)
}

/// Full-jitter backoff: a wait drawn from zero to `base * 2^(attempt - 1)` (capped), and never less
/// than the provider's `Retry-After`. The draw comes from a hash of `seed` and the attempt, so a
/// run's waits repeat.
pub(super) fn backoff(seed: &str, attempt: u32, retry_after: Option<Duration>) -> Duration {
    let ceiling = BACKOFF_BASE
        .saturating_mul(1u32 << (attempt - 1).min(16))
        .min(BACKOFF_CAP);
    let digest = Sha256::digest(format!("{seed}/{attempt}").as_bytes());
    let draw =
        u64::from_be_bytes(digest[..8].try_into().unwrap_or([0; 8])) as f64 / u64::MAX as f64;
    ceiling
        .mul_f64(draw)
        .max(retry_after.unwrap_or(Duration::ZERO))
}
