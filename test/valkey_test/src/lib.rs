use framework_valkey::Valkey;
use framework_valkey::ValkeyConfig;

pub fn client() -> Valkey {
    Valkey::new(ValkeyConfig {
        url: "valkey://valkey.test:6379".to_owned(),
        client: env!("CARGO_PKG_NAME"),
        ..ValkeyConfig::default()
    })
}
