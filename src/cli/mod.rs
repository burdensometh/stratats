mod output;
mod samples;

use samples::{demo, read_batch};
use std::{
    fs::File,
    io::{self, Read},
    path::Path,
};
use stratats::{
    Config, Engine, Error, Predicate, QueryOptions, Result, Span, COARSE_120S, COARSE_300S,
};

const HELP: &str = "StrataTS\n\
  stratats init STORE [CONFIG]\n\
  stratats append STORE BATCH-TSV|-\n\
  stratats flush STORE\n\
  stratats query STORE raw|window|explain START END [metric=NAME] [k=VALUE|k!=VALUE|exists:k|missing:k ...]\n\
  stratats query STORE coarse120|coarse300|explain-coarse120|explain-coarse300 START END [selectors ...]\n\
  stratats plan STORE NOW\n\
  stratats tick STORE [NOW]\n\
  stratats inspect STORE\n\
  stratats audit STORE\n\
  stratats collect STORE\n\
  stratats demo NEW-STORE\n";

pub fn run(args: Vec<String>) -> Result<()> {
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        [] | ["help"] | ["--help"] => print!("{HELP}"),
        ["init", path, rest @ ..] => {
            let config = match rest {
                [] => Config::default(),
                [config] => Config::read(config)?,
                _ => return Err(invalid("init accepts one configuration file")),
            };
            let engine = Engine::create(path, config)?;
            output::inspect(&engine.inspect_view()?);
        }
        ["append", path, source] => {
            let input: Box<dyn Read> = if *source == "-" {
                Box::new(io::stdin().lock())
            } else {
                Box::new(
                    File::open(source)
                        .map_err(|error| invalid(format!("cannot open batch {source}: {error}")))?,
                )
            };
            let engine = Engine::open(path)?;
            output::appended(&engine.append_batch(read_batch(input)?)?);
        }
        ["flush", path] => output::flushed(&Engine::open(path)?.flush()?),
        ["query", path, mode, start, end, selectors @ ..] => {
            let engine = Engine::open(path)?;
            let span = Span::new(integer(start)?, integer(end)?)?;
            let options = select(selectors)?;
            match *mode {
                "raw" => output::raw(&engine.scan_raw(span, &options)?),
                "window" => output::windows(&engine.run_window(span, &options)?),
                "explain" => output::explain(&engine.explain_window(span, &options)?),
                "coarse120" | "coarse-120" | "coarse" => {
                    output::coarse(&engine.run_coarse(span, COARSE_120S, &options)?)
                }
                "coarse300" | "coarse-300" => {
                    output::coarse(&engine.run_coarse(span, COARSE_300S, &options)?)
                }
                "explain-coarse120" | "explain-coarse" => {
                    output::explain_coarse(&engine.explain_coarse(span, COARSE_120S, &options)?)
                }
                "explain-coarse300" => {
                    output::explain_coarse(&engine.explain_coarse(span, COARSE_300S, &options)?)
                }
                _ => {
                    return Err(invalid(
                        "expected raw, window, explain, coarse120, coarse300, explain-coarse120 or explain-coarse300",
                    ))
                }
            }
        }
        ["plan", path, now] => {
            let engine = Engine::open(path)?;
            let plan = engine.plan_tick(integer(now)?)?;
            output::preview(&plan);
        }
        ["tick", path] => output::maintenance(&Engine::open(path)?.tick()?),
        ["tick", path, now] => {
            let engine = Engine::open(path)?;
            let plan = engine.plan_tick(integer(now)?)?;
            output::maintenance(&engine.apply_tick(plan)?);
        }
        ["inspect", path] => output::inspect(&Engine::open(path)?.inspect_view()?),
        ["audit", path] => output::audit(&Engine::open(path)?.audit_storage()?),
        ["collect", path] => {
            let engine = Engine::open(path)?;
            println!("collected blocks={:?}", engine.collect()?);
            for item in engine.collect_artifacts()? {
                println!(
                    "collected artifact={} kind={} bytes={}",
                    item.name,
                    item.kind.name(),
                    item.bytes
                );
            }
        }
        ["demo", path] => demo(Path::new(path))?,
        _ => return Err(invalid(format!("invalid command\n{HELP}"))),
    }
    Ok(())
}

fn select(filters: &[&str]) -> Result<QueryOptions> {
    let mut result = QueryOptions::default();
    for filter in filters {
        if let Some(name) = filter.strip_prefix("metric=") {
            if name.is_empty() || result.metric.replace(name.to_owned()).is_some() {
                return Err(invalid(
                    "metric selector must occur once with a nonempty value",
                ));
            }
            continue;
        }
        let predicate = if let Some(name) = filter.strip_prefix("exists:") {
            Predicate::Exists(selector_name(name)?)
        } else if let Some(name) = filter.strip_prefix("missing:") {
            Predicate::Missing(selector_name(name)?)
        } else if let Some((name, value)) = filter.split_once("!=") {
            Predicate::NotEqual(selector_name(name)?, value.to_owned())
        } else if let Some((name, value)) = filter.split_once('=') {
            Predicate::Equal(selector_name(name)?, value.to_owned())
        } else {
            return Err(invalid(format!("invalid label predicate {filter}")));
        };
        result.labels.push(predicate);
    }
    Ok(result)
}

fn selector_name(input: &str) -> Result<String> {
    if !input.is_empty()
        && input
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        Ok(input.to_owned())
    } else {
        Err(invalid("invalid label key"))
    }
}

pub(super) fn integer(text: &str) -> Result<i64> {
    text.parse()
        .map_err(|_| invalid(format!("expected signed integer at {text:?}")))
}

pub(super) fn invalid(error: impl Into<String>) -> Error {
    Error::Invalid(error.into())
}
