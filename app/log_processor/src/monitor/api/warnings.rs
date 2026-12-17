// an error is an incompatible change, which breaks the consumers of the api, a warning is a compatible one
#[derive(Debug, Default)]
pub(crate) struct ApiWarnings {
    pub(crate) warnings: Vec<String>,
    pub(crate) errors: Vec<String>,
}

impl ApiWarnings {
    pub(super) fn error(&mut self, message: String) {
        self.add(false, message);
    }

    pub(super) fn warning(&mut self, message: String) {
        self.add(true, message);
    }

    // the same change is found once for every reference to the type, keep the first
    pub(super) fn add(&mut self, warning: bool, message: String) {
        let messages = if warning { &mut self.warnings } else { &mut self.errors };
        if !messages.contains(&message) {
            messages.push(message);
        }
    }

    // a change is reported once as error if both request and response refer to it
    pub(super) fn remove_duplicate_warnings(&mut self) {
        self.warnings.retain(|warning| !self.errors.contains(warning));
    }

    pub(crate) const fn result(&self) -> Option<&'static str> {
        if !self.errors.is_empty() {
            Some("ERROR")
        } else if !self.warnings.is_empty() {
            Some("WARN")
        } else {
            None
        }
    }

    // in slack mrkdwn, as the alert shows it
    pub(crate) fn error_message(&self) -> String {
        let mut message = String::new();
        for (title, changes) in [("*incompatible changes*", &self.errors), ("*compatible changes*", &self.warnings)] {
            if changes.is_empty() {
                continue;
            }
            message.push_str(title);
            message.push('\n');
            for change in changes {
                message.push_str("* ");
                message.push_str(change);
                message.push('\n');
            }
        }
        message
    }
}

#[cfg(test)]
mod tests {
    use super::ApiWarnings;

    #[test]
    fn error_message() {
        let mut warnings = ApiWarnings::default();
        warnings.error("error1".to_owned());
        warnings.error("error2".to_owned());
        warnings.warning("warning1".to_owned());
        warnings.warning("warning1".to_owned());

        assert_eq!(warnings.result(), Some("ERROR"));
        assert_eq!(
            warnings.error_message(),
            "*incompatible changes*\n* error1\n* error2\n*compatible changes*\n* warning1\n"
        );
    }

    #[test]
    fn remove_duplicate_warnings() {
        let mut warnings = ApiWarnings::default();
        warnings.warning("change1".to_owned());
        warnings.warning("change2".to_owned());
        warnings.error("change1".to_owned());
        warnings.remove_duplicate_warnings();

        assert_eq!(warnings.warnings, ["change2"]);
        assert_eq!(warnings.errors, ["change1"]);
    }
}
