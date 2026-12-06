use regex::Regex;
use std::sync::OnceLock;

#[derive(Debug, Clone)]
pub struct ParsedDocument {
    pub title: String,
    pub tags: Vec<String>,
    pub links: Vec<String>,
    pub word_count: usize,
}

/// Parse markdown content to extract metadata
pub fn parse_markdown(content: &str) -> ParsedDocument {
    let title = extract_title(content);
    let tags = extract_tags(content);
    let links = extract_links(content);
    let word_count = count_words(content);

    ParsedDocument {
        title,
        tags,
        links,
        word_count,
    }
}

/// Extract title from first H1 heading or use "Untitled"
fn extract_title(content: &str) -> String {
    for line in content.lines() {
        let trimmed = line.trim();
        if let Some(title) = trimmed.strip_prefix('#') {
            let title = title.trim();
            if !title.is_empty() {
                return title.to_string();
            }
        }
    }
    "Untitled".to_string()
}

/// Extract hashtags (#tag)
fn extract_tags(content: &str) -> Vec<String> {
    static TAG_REGEX: OnceLock<Regex> = OnceLock::new();
    let re = TAG_REGEX.get_or_init(|| Regex::new(r"#([a-zA-Z0-9_-]+)").unwrap());

    let mut tags = Vec::new();
    for cap in re.captures_iter(content) {
        if let Some(tag) = cap.get(1) {
            let tag_str = tag.as_str().to_string();
            if !tags.contains(&tag_str) {
                tags.push(tag_str);
            }
        }
    }
    tags
}

/// Extract wikilinks ([[link]])
fn extract_links(content: &str) -> Vec<String> {
    static LINK_REGEX: OnceLock<Regex> = OnceLock::new();
    let re = LINK_REGEX.get_or_init(|| Regex::new(r"\[\[([^\]]+)\]\]").unwrap());

    let mut links = Vec::new();
    for cap in re.captures_iter(content) {
        if let Some(link) = cap.get(1) {
            let link_str = link.as_str().to_string();
            if !links.contains(&link_str) {
                links.push(link_str);
            }
        }
    }
    links
}

/// Count words (simple whitespace-based)
fn count_words(content: &str) -> usize {
    content.split_whitespace().count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_title() {
        let content = "# My Title\n\nContent here.";
        let parsed = parse_markdown(content);
        assert_eq!(parsed.title, "My Title");
    }

    #[test]
    fn test_extract_title_no_h1() {
        let content = "Just some content without a heading.";
        let parsed = parse_markdown(content);
        assert_eq!(parsed.title, "Untitled");
    }

    #[test]
    fn test_extract_tags() {
        let content = "This has #tag1 and #tag2. Also #tag1 again.";
        let parsed = parse_markdown(content);
        assert_eq!(parsed.tags.len(), 2);
        assert!(parsed.tags.contains(&"tag1".to_string()));
        assert!(parsed.tags.contains(&"tag2".to_string()));
    }

    #[test]
    fn test_extract_links() {
        let content = "See [[note1]] and [[note2]]. Also [[note1]] again.";
        let parsed = parse_markdown(content);
        assert_eq!(parsed.links.len(), 2);
        assert!(parsed.links.contains(&"note1".to_string()));
        assert!(parsed.links.contains(&"note2".to_string()));
    }

    #[test]
    fn test_word_count() {
        let content = "This is a test with seven words.";
        let parsed = parse_markdown(content);
        assert_eq!(parsed.word_count, 7);
    }
}
