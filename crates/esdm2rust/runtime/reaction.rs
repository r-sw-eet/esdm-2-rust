//! M9 `reaction` (1002 section 9): the ids that make a policy's, a handler's or a process
//! manager's reaction happen once however often its event is handled.

/// M9 `causation_id`: what a reaction to the `index`th effect of an event records as its cause,
/// `<subscription>:<event id>:<index>`; the write side finds it on a replay and writes nothing.
#[allow(dead_code, reason = "1001 puts M9 in every app; only policies and outbound handlers name a cause")]
pub fn causation_id(subscription: &str, event_id: &str, index: usize) -> String {
    format!("{subscription}:{event_id}:{index}")
}

/// M9 `minted_id`: the id a reaction's create gives its subject, the same on every replay.
#[allow(dead_code, reason = "only a create without a caller-assigned identity mints one")]
pub fn minted_id(causation: Option<&str>) -> String {
    crate::write::minted_id(causation)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reaction_names_its_cause_by_subscription_event_and_index() {
        assert_eq!(causation_id("policy_block_on_fee_1", "41", 0), "policy_block_on_fee_1:41:0");
        assert_eq!(minted_id(Some("handler_send_reminder_1:7:0")), minted_id(Some("handler_send_reminder_1:7:0")));
    }
}
