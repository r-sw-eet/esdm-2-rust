use esdm_model::names::{camel, snake, studly};

#[test]
fn studly_turns_kebab_case_into_studly_case() {
    assert_eq!(studly("order-item"), "OrderItem");
    assert_eq!(studly("task"), "Task");
    assert_eq!(
        studly("quality-check_passed thing"),
        "QualityCheckPassedThing"
    );
}

#[test]
fn camel_turns_kebab_case_into_camel_case() {
    assert_eq!(camel("order-item"), "orderItem");
    assert_eq!(camel("valid-until"), "validUntil");
    assert_eq!(camel("id"), "id");
}

#[test]
fn snake_turns_kebab_case_and_camel_case_into_snake_case() {
    assert_eq!(snake("order-item"), "order_item");
    assert_eq!(snake("orderItem"), "order_item");
    assert_eq!(snake("rm2Widget"), "rm2_widget");
}

#[test]
fn edge_cases_match_the_sibling() {
    assert_eq!(studly("--a--b"), "AB");
    assert_eq!(studly(""), "");
    assert_eq!(camel("Already-studly"), "alreadyStudly");
    assert_eq!(snake("HTTPServer"), "httpserver");
    assert_eq!(snake("getHTTPResponse"), "get_httpresponse");
}
