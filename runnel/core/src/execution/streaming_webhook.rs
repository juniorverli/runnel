//! The webhook streams of a plan: what a host that runs a listener needs to know about them.
//! The feed and the request rules are in [`crate::streaming::WebhookEndpoint`].
use super::ExecutionPlan;
use crate::streaming::{Form, StreamingSettings};

impl ExecutionPlan {
    /// The selected streams read through a webhook, each with its stream key (for
    /// [`ExecutionPlan::attach_record_feed`]) and its settings. A host that finds any starts a
    /// listener before the first run, builds each stream's endpoint and feed with
    /// [`crate::streaming::WebhookEndpoint::new`] and attaches the feed.
    pub fn webhook_streams(&self) -> Vec<(String, StreamingSettings)> {
        self.selected
            .iter()
            .zip(&self.selected_stream_keys)
            .filter_map(|(&index, key)| {
                let settings = &self.streams.get(index)?.streaming.as_ref()?.settings;
                (settings.form == Form::Webhook).then(|| (key.clone(), settings.clone()))
            })
            .collect()
    }
}
