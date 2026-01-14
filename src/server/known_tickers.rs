use std::{
    collections::HashMap,
    fs::File,
    io::{BufRead, BufReader, Cursor},
    path::PathBuf,
};

use anyhow::{Context, anyhow};

// The Rule structure describes a rule (law) for changing a certain value.
// The value is calculated using the following formula:
// Value(time) = r0 + rand(-r1..+r1) + r2 sin(r3 time + r4)
#[derive(Debug, PartialEq)]
pub(crate) struct Rule(f64, f64, f64, f64, f64);

impl Rule {
    fn from_str(rule: &str) -> anyhow::Result<Self> {
        // the string must be of the form r0[,r1[,r2[,r3[,r4]]]],
        // where rx is a real number and r0 > 0, r1 >= 0, r0 > r1 + |r2| and
        // r0 + r1 + |r2| <= 50000 (a limitation based on my considerations of realism)
        let mut rs = [0f64; 5];
        for (i, r) in rule.split(',').enumerate() {
            if i > 4 {
                return Err(anyhow!("Invalid rule format"));
            }
            rs[i] = r.parse()?;
        }
        if rs[0] <= 0.0
            || rs[1] < 0.0
            || rs[0] <= rs[1] + rs[2].abs()
            || rs[0] + rs[1] + rs[2].abs() > 50000.0
        {
            return Err(anyhow!("Incorrect values for the rule"));
        }
        Ok(Self(rs[0], rs[1], rs[2], rs[3], rs[4]))
    }

    pub(crate) fn calculate<F: Fn(f64) -> f64>(&self, time: f64, get_random: F) -> f64 {
        self.0 + get_random(self.1) + self.2 * (self.3 * time + self.4).sin()
    }
}

// The TickerRules structure defines the rules for changing the price, volume,
// and time until the next generation (timeout) for a ticker.
#[derive(Debug)]
pub(crate) struct TickerRules {
    pub(crate) price_change_rule: Rule,
    pub(crate) volume_change_rule: Rule,
    pub(crate) timeout_change_rule: Rule,
}

impl TickerRules {
    // price(time) = 5000 + rand(-1000..+1000) + 1000 * sin(0.001 time)
    const DEFAULT_PRICE_CHANGE_RULE: Rule = Rule(5000.0, 1000.0, 1000.0, 0.001, 0.0);

    // volume(time) = 5000 + rand(-4500..+4500) = 500..9500
    const DEFAULT_VOLUME_CHANGE_RULE: Rule = Rule(5000.0, 4500.0, 0.0, 0.0, 0.0);

    // timeout(time) = 10000 + rand(-9000..+9000) = 1000..19000
    const DEFAULT_TIMEOUT_CHANGE_RULE: Rule = Rule(10000.0, 9000.0, 0.0, 0.0, 0.0);

    pub(crate) fn from_str(rules: &str) -> anyhow::Result<Self> {
        // the string must be in the format
        // [price=r0[,r1[,r2,r3,r4]]] [volume=r0[,r1[,r2,r3,r4]]] [timeout=r0[,r1[,r2,r3,r4]]]
        let mut price_change_rule = TickerRules::DEFAULT_PRICE_CHANGE_RULE;
        let mut volume_change_rule = TickerRules::DEFAULT_VOLUME_CHANGE_RULE;
        let mut timeout_change_rule = TickerRules::DEFAULT_TIMEOUT_CHANGE_RULE;

        for rule in rules.trim().split(' ') {
            let rule = rule.trim();
            if !rule.is_empty() {
                let (name, rule) = rule.split_once('=').context("Invalid rule format")?;
                match name {
                    "price" => price_change_rule = Rule::from_str(rule)?,
                    "volume" => volume_change_rule = Rule::from_str(rule)?,
                    "timeout" => timeout_change_rule = Rule::from_str(rule)?,
                    _ => return Err(anyhow!("Invalid rule format")),
                }
            }
        }

        Ok(Self {
            price_change_rule,
            volume_change_rule,
            timeout_change_rule,
        })
    }
}

// The KnownTickers structure contains the names and rules of all tickers supported by the server.
#[derive(Debug)]
pub(crate) struct KnownTickers {
    tickers: HashMap<String, TickerRules>,
    list: String,
}

impl KnownTickers {
    const DEFAULT_TICKERS: &[u8] = include_bytes!("default_tickers.txt");

    pub(super) fn new(tickers_file: &Option<PathBuf>) -> anyhow::Result<Self> {
        fn read_tickers<R: BufRead>(reader: R) -> anyhow::Result<HashMap<String, TickerRules>> {
            let mut tickers = HashMap::new();
            for line in reader.lines() {
                let line = line?;
                let n = line.find(' ').unwrap_or(line.len());

                let ticker = line[..n].trim();
                if ticker.is_empty() || !ticker.chars().all(|c| c.is_ascii_uppercase()) {
                    return Err(anyhow!("Invalid ticker '{}'", ticker));
                } else if tickers.contains_key(ticker) {
                    return Err(anyhow!("Duplicate ticker '{}'", ticker));
                }

                let rules = TickerRules::from_str(&line[n..])
                    .with_context(|| format!("Invalid rules for ticker '{}'", ticker))?;
                tickers.insert(ticker.into(), rules);
            }
            Ok(tickers)
        }

        let tickers = if let Some(file) = tickers_file {
            let file = File::open(file)?;
            let reader = BufReader::new(file);
            read_tickers(reader)?
        } else {
            let reader = Cursor::new(KnownTickers::DEFAULT_TICKERS);
            read_tickers(reader).expect("Default tickers must be valid")
        };

        if tickers.is_empty() {
            return Err(anyhow!("The list of known tickers is empty"));
        }

        let mut list: Vec<&str> = tickers.iter().map(|(k, _)| k.as_str()).collect();
        list.sort_unstable();
        let list = list.join(",").to_string();

        Ok(Self { tickers, list })
    }

    pub(crate) fn len(&self) -> usize {
        self.tickers.len()
    }

    pub(crate) fn iter(&self) -> std::collections::hash_map::Iter<'_, String, TickerRules> {
        self.tickers.iter()
    }

    pub(crate) fn contains(&self, ticker: &str) -> bool {
        self.tickers.contains_key(ticker)
    }

    pub(crate) fn get_ticker<'a>(&'a self, ticker: &str) -> &'a str {
        self.tickers
            .get_key_value(ticker)
            .expect("The ticker must exist")
            .0
    }

    pub(crate) fn get_tickers(&self) -> String {
        self.list.clone()
    }

    pub(crate) fn get_rules(&self, ticker: &str) -> &TickerRules {
        self.tickers.get(ticker).expect("The ticker must exist")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rule() {
        #[rustfmt::skip]
        let data = [
            ("", false, None),
            ("1234.5", true, Some(Rule(1234.5, 0., 0., 0., 0.))),
            ("1234.5,678.9", true, Some(Rule(1234.5, 678.9, 0., 0., 0.))),
            ("1234.5,678.9,98.7", true, Some(Rule(1234.5, 678.9, 98.7, 0., 0.))),
            ("1234.5,678.9,98.7,0.654",true, Some(Rule(1234.5, 678.9, 98.7, 0.654, 0.))),
            ("1234.5,678.9,98.7,0.654,3.14", true, Some(Rule(1234.5, 678.9, 98.7, 0.654, 3.14))),
            ("1234.5,678.9,98.7,0.654,3.14,1.1", false, None),
            ("1234.5,67a.9,98.7,0.654,3.14", false, None),
            ("1234.5,678.9;98.7,0.654,3.14", false, None),
            ("1000,100,10,1,0.1", true, Some(Rule(1000., 100., 10., 1., 0.1))),
            ("1000,990,10,1,0.1", false, None),
            ("1000,989,10,1,0.1", true, Some(Rule(1000., 989., 10., 1., 0.1))),
        ];

        for (rule_str, is_ok, expected_rule) in data {
            let rule = Rule::from_str(rule_str);
            assert_eq!(rule.is_ok(), is_ok);
            if is_ok {
                assert_eq!(rule.unwrap(), expected_rule.unwrap());
            }
        }
    }

    #[test]
    fn test_ticker_rules() {
        let data = [
            (
                "",
                true,
                Some((
                    TickerRules::DEFAULT_PRICE_CHANGE_RULE,
                    TickerRules::DEFAULT_VOLUME_CHANGE_RULE,
                    TickerRules::DEFAULT_TIMEOUT_CHANGE_RULE,
                )),
            ),
            (
                "price=1234.5",
                true,
                Some((
                    Rule(1234.5, 0., 0., 0., 0.),
                    TickerRules::DEFAULT_VOLUME_CHANGE_RULE,
                    TickerRules::DEFAULT_TIMEOUT_CHANGE_RULE,
                )),
            ),
            (
                "volume=1234.5",
                true,
                Some((
                    TickerRules::DEFAULT_PRICE_CHANGE_RULE,
                    Rule(1234.5, 0., 0., 0., 0.),
                    TickerRules::DEFAULT_TIMEOUT_CHANGE_RULE,
                )),
            ),
            (
                "timeout=1234.5",
                true,
                Some((
                    TickerRules::DEFAULT_PRICE_CHANGE_RULE,
                    TickerRules::DEFAULT_VOLUME_CHANGE_RULE,
                    Rule(1234.5, 0., 0., 0., 0.),
                )),
            ),
            (
                "price=1234.5 volume=678.9 timeout=500",
                true,
                Some((
                    Rule(1234.5, 0., 0., 0., 0.),
                    Rule(678.9, 0., 0., 0., 0.),
                    Rule(500., 0., 0., 0., 0.),
                )),
            ),
            (
                "price=1234.5 volume=678.9 timeout=500 price=2345.6",
                true,
                Some((
                    Rule(2345.6, 0., 0., 0., 0.),
                    Rule(678.9, 0., 0., 0., 0.),
                    Rule(500., 0., 0., 0., 0.),
                )),
            ),
            ("pric=1234.5 volume=678.9 timeout=500", false, None),
        ];

        for (rules_str, is_ok, expected_rules) in data {
            let ticker_rules = TickerRules::from_str(rules_str);
            assert_eq!(ticker_rules.is_ok(), is_ok);
            if is_ok {
                let ticker_rules = ticker_rules.unwrap();
                let expected_rules = expected_rules.unwrap();
                assert_eq!(ticker_rules.price_change_rule, expected_rules.0);
                assert_eq!(ticker_rules.volume_change_rule, expected_rules.1);
                assert_eq!(ticker_rules.timeout_change_rule, expected_rules.2);
            }
        }
    }

    #[test]
    fn test_rule_calculate() {
        let data = [
            (
                Rule(1000., 100., 10., 1., 0.1),
                1.,
                50.,
                1000. + 50. + 10. * ((1. * 1. + 0.1) as f64).sin(),
            ),
            (Rule(1000., 500., 0., 0., 0.), 12., 364., 1000. + 364.),
            (Rule(1000., 500., 0., 0., 0.), 27., -364., 1000. - 364.),
        ];

        for (rule, time, random, expected) in data {
            let value = rule.calculate(time, |_| random);
            assert_eq!(value, expected);
        }
    }
}
