//! The conditional requests of a stream read in one request: the first request sends the
//! validators the last commit stored, and the response of the read keeps its own for the commit.
use super::*;

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Add `If-None-Match` and `If-Modified-Since` to the request of a conditional stream, from the
    /// validators the last commit stored for it. They are taken once, so only the first request of
    /// the run carries them. Returns the digest of the request's URL, which the validators of the
    /// response are stored under, for a request of a conditional stream that a commit follows; a
    /// check, a sample, a repair or a read has no commit and sends nothing.
    pub(super) fn conditional_request(
        &mut self,
        stream: &Stream,
        index: usize,
        request: &mut execution::HttpRequest,
    ) -> Option<String> {
        if !stream.conditional_get
            || !matches!(self.mode, Mode::Extract)
            || self.plan.repair.is_some()
        {
            return None;
        }
        let validators = self
            .lease_supervisor
            .as_deref_mut()
            .and_then(|supervisor| supervisor.take_http_validators(index));
        if let Some(validators) = validators {
            for (name, value) in
                execution::conditional_get::request_headers(&validators, &request.url)
            {
                request.headers.insert(name.to_owned(), value);
            }
        }
        Some(execution::conditional_get::digest_of_request(request))
    }

    /// Keep the validators of the `200` response of a conditional request, for the commit to store
    /// with the stream's cursor; a response that brings none (or none the checkpoint accepts)
    /// leaves the stream without, and the next run sends an ordinary request.
    pub(super) fn note_validators(
        &mut self,
        index: usize,
        url_digest: Option<&str>,
        status: u16,
        headers: &BTreeMap<String, String>,
    ) {
        let Some(url_digest) = url_digest.filter(|_| status == 200) else {
            return;
        };
        match execution::conditional_get::from_response(headers, url_digest) {
            Some(validators) => {
                self.report.http_validators.insert(index, validators);
            }
            None => {
                self.report.http_validators.remove(&index);
            }
        }
    }
}
