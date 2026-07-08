use super::*;

#[test]
fn object_store_config_options_accept_dot_and_underscore_prefixes() {
    let options = HashMap::from([
        (
            "object_store_config.aws_endpoint".to_string(),
            "http://127.0.0.1:9000".to_string(),
        ),
        (
            "object_store_config_aws_region".to_string(),
            "us-east-1".to_string(),
        ),
        ("object_store_url".to_string(), "s3://mybucket".to_string()),
    ]);

    let mut config = object_store_config_options(&options);
    config.sort();

    assert_eq!(
        config,
        vec![
            (
                "aws_endpoint".to_string(),
                "http://127.0.0.1:9000".to_string()
            ),
            ("aws_region".to_string(), "us-east-1".to_string()),
        ]
    );
}
