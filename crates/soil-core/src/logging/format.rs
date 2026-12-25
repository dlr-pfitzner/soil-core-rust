pub fn format_message(message: &str, arguments: &[String]) -> String {
    match try_format_message(message, arguments) {
        Ok(formatted) => formatted,
        Err(error) => format!("{message} [formatting error: {error}; arguments: {arguments:?}]"),
    }
}

fn try_format_message(message: &str, arguments: &[String]) -> Result<String, String> {
    let mut output = String::new();
    let mut characters = message.chars();
    let mut index = 0;
    while let Some(character) = characters.next() {
        if character != '%' {
            output.push(character);
            continue;
        }
        let specifier = characters
            .next()
            .ok_or_else(|| "incomplete format placeholder".to_owned())?;
        if specifier == '%' {
            output.push('%');
            continue;
        }
        let argument = arguments
            .get(index)
            .ok_or_else(|| "not enough arguments".to_owned())?;
        index += 1;
        match specifier {
            's' => output.push_str(argument),
            'r' => output.push_str(&format!("{argument:?}")),
            'd' | 'i' => {
                let value = argument
                    .parse::<i64>()
                    .map_err(|error| format!("invalid integer argument: {error}"))?;
                output.push_str(&value.to_string());
            }
            'f' => {
                let value = argument
                    .parse::<f64>()
                    .map_err(|error| format!("invalid floating-point argument: {error}"))?;
                output.push_str(&format!("{value:.6}"));
            }
            _ => return Err(format!("unsupported format placeholder %{specifier}")),
        }
    }
    if index != arguments.len() {
        return Err("too many arguments".to_owned());
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::format_message;

    fn arguments(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn formats_supported_placeholders() {
        assert_eq!(
            format_message("%s:%d", &arguments(&["127.0.0.1", "12345"])),
            "127.0.0.1:12345"
        );
        assert_eq!(format_message("100%% %s", &arguments(&["ok"])), "100% ok");
        assert_eq!(format_message("%f", &arguments(&["2.5"])), "2.500000");
        assert_eq!(format_message("%r", &arguments(&["x"])), "\"x\"");
    }

    #[test]
    fn failures_keep_the_message_and_arguments() {
        for (message, arguments) in [
            ("connected to {}:{}", arguments(&["127.0.0.1", "12345"])),
            ("%s and %s", arguments(&["1"])),
            ("%d", arguments(&["text"])),
            ("100% sure %s", arguments(&["1"])),
        ] {
            let result = format_message(message, &arguments);
            assert!(result.starts_with(&format!("{message} [formatting error: ")));
            assert!(result.contains(&format!("{arguments:?}")));
        }
    }
}
