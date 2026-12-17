use anyhow::{Context, Result, bail};
use quick_xml::{Reader, events::Event};
use std::{collections::BTreeMap, fs, path::Path};

#[derive(Default)]
pub struct Configuration {
    values: BTreeMap<String, (String, bool)>,
}

impl Configuration {
    pub fn load(&mut self, path: &Path) -> Result<()> {
        let xml = fs::read_to_string(path)
            .with_context(|| format!("read configuration {}", path.display()))?;
        let mut reader = Reader::from_str(&xml);
        let mut stack = Vec::<String>::new();
        let mut fields = BTreeMap::<String, String>::new();
        let mut parsed = Vec::new();
        let mut root = false;
        loop {
            match reader.read_event()? {
                Event::Start(element) => {
                    let tag = String::from_utf8(element.name().as_ref().to_vec())?;
                    if stack.is_empty() {
                        if root || tag != "configuration" {
                            bail!("expected one configuration root");
                        }
                        root = true;
                    }
                    if stack.len() == 1 && tag == "property" {
                        fields.clear();
                    }
                    stack.push(tag);
                }
                Event::Empty(element) => {
                    let tag = String::from_utf8(element.name().as_ref().to_vec())?;
                    if stack.is_empty() {
                        if root || tag != "configuration" {
                            bail!("expected one configuration root");
                        }
                        root = true;
                    } else if stack.len() == 2 && stack[1] == "property" {
                        fields.entry(tag).or_default();
                    }
                }
                Event::Text(value) => {
                    let text = value.unescape()?;
                    if stack.len() == 3 && stack[1] == "property" {
                        fields.entry(stack[2].clone()).or_default().push_str(&text);
                    } else if stack.is_empty() && !text.trim().is_empty() {
                        bail!("text outside configuration root");
                    }
                }
                Event::CData(value) => {
                    if stack.len() == 3 && stack[1] == "property" {
                        fields
                            .entry(stack[2].clone())
                            .or_default()
                            .push_str(std::str::from_utf8(&value)?);
                    }
                }
                Event::End(_) => {
                    if stack.len() == 2 && stack[1] == "property" {
                        let name = fields
                            .get("name")
                            .map(|value| value.trim())
                            .filter(|value| !value.is_empty())
                            .context("configuration property has no name")?
                            .to_owned();
                        if let Some(value) = fields.get("value") {
                            let is_final = fields
                                .get("final")
                                .is_some_and(|value| value.trim() == "true");
                            parsed.push((name, value.clone(), is_final));
                        }
                    }
                    stack.pop();
                }
                Event::DocType(_) => bail!("configuration DOCTYPE is unsupported"),
                Event::Eof => break,
                _ => {}
            }
        }
        if !root || !stack.is_empty() {
            bail!("missing or incomplete configuration root");
        }
        for (name, value, is_final) in parsed {
            if !self.values.get(&name).is_some_and(|(_, locked)| *locked) {
                self.values.insert(name, (value, is_final));
            }
        }
        Ok(())
    }

    pub fn set(&mut self, name: String, value: String) {
        self.values.insert(name, (value, false));
    }
    pub fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(|(value, _)| value.as_str())
    }
    pub fn boolean(&self, name: &str, default: bool) -> Result<bool> {
        match self.get(name).map(str::trim) {
            None => Ok(default),
            Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
            Some(value) => bail!("invalid boolean for {name}: {value}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resource_final_and_command_overlay() -> Result<()> {
        let file = tempfile::NamedTempFile::new()?;
        fs::write(
            file.path(),
            "<configuration><property><name>hive.cli.print.header</name><value>true</value><final>true</final></property><property><name>hive.cli.print.header</name><value>false</value></property></configuration>",
        )?;
        let mut config = Configuration::default();
        config.load(file.path())?;
        assert!(config.boolean("hive.cli.print.header", false)?);
        config.set("hive.cli.print.header".into(), "false".into());
        assert!(!config.boolean("hive.cli.print.header", true)?);
        fs::write(
            file.path(),
            "<configuration><property><name>bad</name><value>value</value></property>",
        )?;
        assert!(config.load(file.path()).is_err());
        assert_eq!(config.get("bad"), None);
        Ok(())
    }
}
