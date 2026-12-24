use std::path::PathBuf;

use anyhow::bail;
use kurir_ai_core::{detect_tags, load_config};

const HELP: &str = "\
usage: kurir-ai <command>

  tags    what this machine can do

The config file is kurir-ai.toml, or the one KURIR_AI_CONFIG points to.";

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let config = || {
        let path = std::env::var_os("KURIR_AI_CONFIG").unwrap_or("kurir-ai.toml".into());
        load_config(&PathBuf::from(path))
    };
    match args[..] {
        ["tags"] => {
            for tag in detect_tags(&config()?.tags).0 {
                println!("{tag}");
            }
        }
        [] | ["help" | "--help" | "-h"] => println!("{HELP}"),
        _ => bail!("unknown command\n\n{HELP}"),
    }
    Ok(())
}
