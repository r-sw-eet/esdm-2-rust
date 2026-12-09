use serde_json::json;

use crate::kit::recorded;
use crate::school::{first_of, running, working};

const POLICY: &str = "policy_open_the_right_1";

// blueprint-test: R10-4.taken-subject-is-final-for-a-policy
#[tokio::test]
async fn taken_subject_is_final_for_a_policy() {
    let log = recorded();
    let app = working().await;
    let warned = || log.lines().iter().filter(|l| l.contains(" WARN ") && l.contains("open-right")).count();
    let left = async |left: &str, right: &str| app.put("lab.left.left-opened", &format!("/left/{left}"), json!({ "left": left, "right": right })).await;
    left("l1", "r1").await;
    app.settled(POLICY).await;
    crate::policies::on_open_the_right(app.state.clone(), first_of(&app, "/left/l1").await).await.expect("a reaction");
    assert_eq!(warned(), 0);
    left("l2", "r1").await;
    left("l3", "r3").await;
    app.settled(POLICY).await;
    assert_eq!((warned(), app.state_of(POLICY).await), (1, running()));
    assert_eq!(app.of("lab.right.right-opened").await.into_iter().map(|e| e.data["right"].clone()).collect::<Vec<_>>(), [json!("r1"), json!("r3")]);
}
