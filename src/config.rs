//! Command line configuration. Options are named after redis.conf.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub bind: IpAddr,
    pub port: u16,
    /// Directory of the snapshot file.
    pub dir: PathBuf,
    pub dbfilename: String,
    /// Snapshot after `secs` seconds if at least `changes` writes happened,
    /// for any of the rules. Empty disables automatic snapshots.
    pub save: Vec<SaveRule>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SaveRule {
    pub secs: u64,
    pub changes: u64,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 6379,
            dir: PathBuf::from("."),
            dbfilename: "dump.rdb".into(),
            // redis' defaults
            save: parse_save("3600 1 300 100 60 10000").unwrap(),
        }
    }
}

pub const USAGE: &str = "usage: rotom [options]
  --port <port>          TCP port (default 6379)
  --bind <addr>          address to listen on (default 0.0.0.0)
  --dir <path>           directory of the snapshot file (default .)
  --dbfilename <name>    snapshot file name (default dump.rdb)
  --save \"<secs> <changes> ...\"
                         snapshot rules (default \"3600 1 300 100 60 10000\");
                         \"\" disables automatic snapshots";

/// Parses `"secs changes [secs changes ...]"`.
pub fn parse_save(s: &str) -> Result<Vec<SaveRule>, String> {
    let nums = s
        .split_whitespace()
        .map(|n| {
            n.parse::<u64>()
                .map_err(|_| format!("invalid save rule {s:?}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if !nums.len().is_multiple_of(2) {
        return Err(format!(
            "invalid save rule {s:?}: want pairs of <secs> <changes>"
        ));
    }
    Ok(nums
        .chunks(2)
        .map(|p| SaveRule {
            secs: p[0],
            changes: p[1],
        })
        .collect())
}

impl Config {
    /// Parses command line arguments (without the program name).
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Config, String> {
        let mut c = Config::default();
        let mut args = args.into_iter();
        while let Some(opt) = args.next() {
            let mut value = || {
                args.next()
                    .ok_or_else(|| format!("missing value for {opt}"))
            };
            match opt.as_str() {
                "-p" | "--port" => {
                    c.port = value()?.parse().map_err(|_| "invalid port".to_string())?;
                }
                "--bind" => {
                    c.bind = value()?
                        .parse()
                        .map_err(|_| "invalid bind address".to_string())?
                }
                "--dir" => c.dir = PathBuf::from(value()?),
                "--dbfilename" => {
                    let name = value()?;
                    if name.is_empty() || name.contains('/') {
                        return Err("dbfilename must be a plain file name".into());
                    }
                    c.dbfilename = name;
                }
                "--save" => c.save = parse_save(&value()?)?,
                "-h" | "--help" => return Err(String::new()),
                _ => return Err(format!("unknown option {opt}")),
            }
        }
        Ok(c)
    }

    pub fn addr(&self) -> SocketAddr {
        SocketAddr::new(self.bind, self.port)
    }

    pub fn rdb_path(&self) -> PathBuf {
        self.dir.join(&self.dbfilename)
    }

    /// The save rules formatted like redis' CONFIG GET save.
    pub fn save_string(&self) -> String {
        let parts: Vec<String> = self
            .save
            .iter()
            .map(|r| format!("{} {}", r.secs, r.changes))
            .collect();
        parts.join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Config, String> {
        Config::from_args(args.iter().map(|s| s.to_string()))
    }

    #[test]
    fn defaults() {
        let c = parse(&[]).unwrap();
        assert_eq!(c, Config::default());
        assert_eq!(c.addr().to_string(), "0.0.0.0:6379");
        assert_eq!(c.save_string(), "3600 1 300 100 60 10000");
        assert_eq!(c.rdb_path(), PathBuf::from("./dump.rdb"));
    }

    #[test]
    fn options() {
        let c = parse(&[
            "--port",
            "7000",
            "--bind",
            "127.0.0.1",
            "--dir",
            "/tmp/x",
            "--dbfilename",
            "a.rdb",
            "--save",
            "10 2",
        ])
        .unwrap();
        assert_eq!(c.addr().to_string(), "127.0.0.1:7000");
        assert_eq!(c.rdb_path(), PathBuf::from("/tmp/x/a.rdb"));
        assert_eq!(
            c.save,
            vec![SaveRule {
                secs: 10,
                changes: 2
            }]
        );
        assert_eq!(parse(&["--save", ""]).unwrap().save, vec![]);
        assert_eq!(parse(&["-p", "1"]).unwrap().port, 1);
    }

    #[test]
    fn errors() {
        assert!(parse(&["--port"]).is_err());
        assert!(parse(&["--port", "x"]).is_err());
        assert!(parse(&["--port", "70000"]).is_err());
        assert!(parse(&["--bind", "nope"]).is_err());
        assert!(parse(&["--save", "10"]).is_err());
        assert!(parse(&["--save", "10 x"]).is_err());
        assert!(parse(&["--dbfilename", "a/b"]).is_err());
        assert!(parse(&["--nope"]).is_err());
        assert_eq!(parse(&["--help"]), Err(String::new()));
    }
}
