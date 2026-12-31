use super::{ContentBlock, Extracted};
use crate::storage::sha256_hex;
use crate::url::{MAX_URL_BYTES, normalize_url};
use ::url::Url;
use scraper::{ElementRef, Html, Node, Selector};
use std::collections::{BTreeSet, HashMap};
use std::ops::{Deref, Range};
use std::time::Instant;

/// Links kept from one page. An ordinary page stays far below both; they stop a small page from
/// filling memory with links that a long `<base href>` repeats.
const MAX_LINKS: usize = 100_000;
const MAX_LINK_BYTES: usize = 16 * 1024 * 1024;

const TIMED_OUT: &str = "extraction_cpu_budget_exceeded";

pub(crate) fn extract(html: &str, page_url: &Url, minimum: usize) -> Result<Extracted, String> {
    extract_until(None, html, page_url, minimum)
}

/// Like [`extract`], but reject the page once `deadline` has passed. HTML parsing itself cannot be
/// interrupted.
pub(crate) fn extract_until(
    deadline: Option<Instant>,
    html: &str,
    page_url: &Url,
    minimum: usize,
) -> Result<Extracted, String> {
    let document = Html::parse_document(html);
    let mut outline = Outline::new(&document, deadline)?;
    let mains = outline
        .scopes
        .iter()
        .filter(|scope| scope.is_main && !scope.hidden);
    let mut candidates = Vec::new();
    if mains.clone().count() == 1 {
        candidates.extend(mains.map(|scope| (scope.clone(), "semantic_main")));
    }
    let readability_scope = outline
        .scopes
        .iter()
        .filter(|scope| scope.is_readable && !scope.hidden)
        .max_by_key(|scope| outline.useful_characters(scope));
    candidates.extend(readability_scope.map(|scope| (scope.clone(), "readability")));
    let root = document.root_element();
    let whole_page = outline.scopes.iter().find(|scope| scope.element == root);
    candidates.extend(whole_page.map(|scope| (scope.clone(), "cleaned_body")));

    let (title, description, language, canonical_url, base_url) =
        document_metadata(&document, page_url, deadline)?;
    for (scope, extraction_method) in candidates {
        if outline.useful_characters(&scope) < minimum {
            continue;
        }
        let blocks = outline.blocks.drain(scope.blocks).collect::<Vec<_>>();
        let (identity, content) = block_representation(&blocks);
        let mut links = BTreeSet::new();
        let mut link_bytes = 0;
        // A relative link repeats the base, so with an over-long one only absolute links are kept.
        let link_base = (base_url.as_str().len() <= MAX_URL_BYTES).then_some(&base_url);
        for element in &outline.links[scope.links] {
            check(deadline)?;
            let Some(href) = element.attr("href") else {
                continue;
            };
            let Some(url) = Url::options()
                .base_url(link_base)
                .parse(href)
                .ok()
                .and_then(|url| normalize_url(url).ok())
                .filter(|url| url.len() <= MAX_URL_BYTES && !links.contains(url))
            else {
                continue;
            };
            link_bytes += url.len();
            if links.len() == MAX_LINKS || link_bytes > MAX_LINK_BYTES {
                break;
            }
            links.insert(url);
        }
        let title = if title.is_empty() {
            blocks
                .iter()
                .find_map(|block| match block {
                    ContentBlock::Heading { text, .. } => Some(text.clone()),
                    _ => None,
                })
                .unwrap_or_default()
        } else {
            title.clone()
        };
        check(deadline)?;
        return Ok(Extracted {
            title,
            description: description.clone(),
            language: language.clone(),
            canonical_url: canonical_url.clone(),
            extraction_method,
            content,
            identity: identity.clone(),
            content_hash: sha256_hex(identity.as_bytes()),
            blocks,
            links: links.into_iter().collect(),
        });
    }
    Err("useful_content_below_minimum".into())
}

fn check(deadline: Option<Instant>) -> Result<(), String> {
    match deadline {
        Some(deadline) if Instant::now() > deadline => Err(TIMED_OUT.into()),
        _ => Ok(()),
    }
}

type Metadata = (String, Option<String>, Option<String>, Option<String>, Url);

fn document_metadata(
    document: &Html,
    page_url: &Url,
    deadline: Option<Instant>,
) -> Result<Metadata, String> {
    let title_selector = Selector::parse("title").expect("valid selector");
    let mut title = String::new();
    for element in document.select(&title_selector) {
        // SVG titles can be nested, so each of them may read the same text again.
        check(deadline)?;
        title = clean(&element.text().collect::<Vec<_>>().join(" "));
        if !title.is_empty() {
            break;
        }
    }
    let meta_selector = Selector::parse("meta").expect("valid selector");
    let description = document.select(&meta_selector).find_map(|element| {
        let name = element
            .attr("name")
            .or_else(|| element.attr("property"))
            .unwrap_or_default();
        if name.eq_ignore_ascii_case("description") || name.eq_ignore_ascii_case("og:description") {
            element
                .attr("content")
                .map(clean)
                .filter(|value| !value.is_empty())
        } else {
            None
        }
    });
    let language = document
        .root_element()
        .attr("lang")
        .map(clean)
        .filter(|value| reliable_language(value));
    let base_url = Selector::parse("base[href]")
        .ok()
        .and_then(|selector| document.select(&selector).next())
        .and_then(|element| element.attr("href"))
        .and_then(|href| page_url.join(href).ok())
        .unwrap_or_else(|| page_url.clone());
    let canonical_url = Selector::parse("link[href]").ok().and_then(|selector| {
        document.select(&selector).find_map(|element| {
            let canonical = element.attr("rel").is_some_and(|rel| {
                rel.split_whitespace()
                    .any(|value| value.eq_ignore_ascii_case("canonical"))
            });
            canonical
                .then(|| element.attr("href"))
                .flatten()
                .and_then(|href| base_url.join(href).ok())
                .and_then(|url| normalize_url(url).ok())
        })
    });
    Ok((title, description, language, canonical_url, base_url))
}

fn reliable_language(value: &str) -> bool {
    let mut parts = value.split('-');
    let Some(primary) = parts.next() else {
        return false;
    };
    (2..=8).contains(&primary.len())
        && primary
            .chars()
            .all(|character| character.is_ascii_alphabetic())
        && parts.all(|part| {
            !part.is_empty()
                && part.len() <= 8
                && part
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric())
        })
}

/// scraper does not export this type.
type TreeNode<'a> = <ElementRef<'a> as Deref>::Target;

/// What a page can yield, found in one walk over the document: scopes may be nested, and looking at
/// each one on its own repeats the work. Blocks and links are in walking order, so that a scope is
/// a range of each.
///
/// After misnested tags the parser's tree is not consistent: some nodes name another parent than
/// the one that lists them, or are listed nowhere. Whether a node is hidden follows from the
/// parents that are named, and a scope reaches as far as a walk that starts at it.
#[derive(Default)]
struct Outline<'a> {
    blocks: Vec<ContentBlock>,
    /// Useful characters before each block and, at the end, in all of them.
    useful_before: Vec<usize>,
    links: Vec<ElementRef<'a>>,
    scopes: Vec<Scope<'a>>,
    scope_of: HashMap<*const Node, usize>,
    levels: HashMap<*const Node, Level>,
}

/// An element that the content may be taken from, with everything below it.
#[derive(Clone)]
struct Scope<'a> {
    element: ElementRef<'a>,
    is_main: bool,
    is_readable: bool,
    hidden: bool,
    walked: bool,
    blocks: Range<usize>,
    links: Range<usize>,
}

/// What a node means for the nodes below it.
#[derive(Clone, Copy, Default)]
struct Level {
    hidden: bool,
    is_block: bool,
    /// There is a block further up. A block directly inside another one still counts.
    in_block: bool,
}

impl<'a> Outline<'a> {
    fn new(document: &'a Html, deadline: Option<Instant>) -> Result<Self, String> {
        let mut outline = Self {
            useful_before: vec![0],
            ..Self::default()
        };
        let main_selector = Selector::parse("main, [role='main']").expect("valid selector");
        let readability_selector = Selector::parse(
            "article, [role='article'], .article, .content, .main-content, #content, .document",
        )
        .expect("valid selector");
        let root = document.root_element();
        for node in document.tree.nodes() {
            let Some(element) = ElementRef::wrap(node).filter(|node| node.parent().is_some())
            else {
                continue;
            };
            let is_main = main_selector.matches(&element);
            let is_readable = readability_selector.matches(&element);
            if is_main || is_readable || element == root {
                let hidden = outline.above(node).hidden;
                outline.scope_of.insert(node.value(), outline.scopes.len());
                outline.scopes.push(Scope {
                    element,
                    is_main,
                    is_readable,
                    hidden,
                    walked: false,
                    blocks: 0..0,
                    links: 0..0,
                });
            }
        }
        outline.walk(document.tree.root(), deadline)?;
        for index in 0..outline.scopes.len() {
            if !outline.scopes[index].walked {
                let start = *outline.scopes[index].element;
                outline.walk(start, deadline)?;
                // It may have ended elsewhere.
                outline.leave(start);
            }
        }
        Ok(outline)
    }

    /// Visit `start` and everything below it.
    fn walk(&mut self, start: TreeNode<'a>, deadline: Option<Instant>) -> Result<(), String> {
        let link_selector = Selector::parse("a[href]").expect("valid selector");
        let mut node = start;
        loop {
            check(deadline)?;
            self.enter(node, &link_selector);
            if let Some(child) = node.first_child() {
                node = child;
                continue;
            }
            node = loop {
                self.leave(node);
                if node == start && node.parent().is_some() {
                    return Ok(());
                }
                if let Some(next) = node.next_sibling() {
                    break next;
                }
                let Some(parent) = node.parent() else {
                    return Ok(());
                };
                node = parent;
            };
        }
    }

    fn enter(&mut self, node: TreeNode<'a>, link_selector: &Selector) {
        let above = self.above(node);
        if let Some(element) = ElementRef::wrap(node).filter(|_| !above.hidden) {
            if BLOCKS.contains(&element.value().name()) && !above.in_block {
                self.push_block(element);
            }
            if link_selector.matches(&element) {
                self.links.push(element);
            }
        }
        // A scope does not include its own element.
        let (blocks, links) = (self.blocks.len(), self.links.len());
        if let Some(scope) = self.unwalked_scope(node) {
            scope.blocks = blocks..blocks;
            scope.links = links..links;
        }
    }

    fn leave(&mut self, node: TreeNode<'a>) {
        let (blocks, links) = (self.blocks.len(), self.links.len());
        if let Some(scope) = self.unwalked_scope(node) {
            scope.blocks.end = blocks;
            scope.links.end = links;
            scope.walked = true;
        }
    }

    fn unwalked_scope(&mut self, node: TreeNode<'a>) -> Option<&mut Scope<'a>> {
        let index = *self.scope_of.get(&std::ptr::from_ref(node.value()))?;
        Some(&mut self.scopes[index]).filter(|scope| !scope.walked)
    }

    /// What the named ancestors of `node` mean for it.
    fn above(&mut self, node: TreeNode<'a>) -> Level {
        let mut unknown = Vec::new();
        let mut level = Level::default();
        let mut parent = node.parent();
        while let Some(node) = parent {
            if let Some(known) = self.levels.get(&std::ptr::from_ref(node.value())) {
                level = *known;
                break;
            }
            unknown.push(node);
            parent = node.parent();
        }
        for node in unknown.into_iter().rev() {
            let element = ElementRef::wrap(node);
            level = Level {
                hidden: level.hidden || element.is_some_and(hides_content),
                is_block: element.is_some_and(|element| BLOCKS.contains(&element.value().name())),
                in_block: level.in_block || level.is_block,
            };
            self.levels.insert(node.value(), level);
        }
        level
    }

    fn push_block(&mut self, element: ElementRef<'_>) {
        let tag = element.value().name();
        let raw = element
            .text()
            .collect::<Vec<_>>()
            .join(if tag == "pre" { "" } else { " " });
        let text = if tag == "pre" {
            clean_code(&raw)
        } else {
            clean(&raw)
        };
        if text.is_empty() {
            return;
        }
        let block = if let Some(level) = tag.strip_prefix('h').and_then(|value| value.parse().ok())
        {
            ContentBlock::Heading { level, text }
        } else if tag == "pre" {
            ContentBlock::Code(text)
        } else {
            ContentBlock::Prose(text)
        };
        let useful = match &block {
            ContentBlock::Prose(text) | ContentBlock::Code(text) => text
                .chars()
                .filter(|character| !character.is_whitespace())
                .count(),
            ContentBlock::Heading { .. } => 0,
        };
        self.useful_before
            .push(self.useful_before[self.blocks.len()] + useful);
        self.blocks.push(block);
    }

    fn useful_characters(&self, scope: &Scope<'_>) -> usize {
        self.useful_before[scope.blocks.end] - self.useful_before[scope.blocks.start]
    }
}

fn block_representation(blocks: &[ContentBlock]) -> (String, String) {
    let identity = blocks
        .iter()
        .map(|block| match block {
            ContentBlock::Heading { level, text } => format!("heading:{level}:{text}"),
            ContentBlock::Prose(text) => format!("prose:{text}"),
            ContentBlock::Code(text) => format!("code:{text}"),
        })
        .collect::<Vec<_>>()
        .join("\n");
    let content = blocks
        .iter()
        .map(|block| match block {
            ContentBlock::Heading { text, .. }
            | ContentBlock::Prose(text)
            | ContentBlock::Code(text) => text.as_str(),
        })
        .collect::<Vec<_>>()
        .join("\n");
    (identity, content)
}

const BLOCKS: &[&str] = &[
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "p",
    "pre",
    "li",
    "blockquote",
    "dt",
    "dd",
    "td",
    "th",
];

/// Whether nothing below this element is content.
fn hides_content(element: ElementRef<'_>) -> bool {
    const EXCLUDED: &[&str] = &[
        "head", "script", "style", "noscript", "template", "nav", "footer", "aside",
    ];
    EXCLUDED.contains(&element.value().name())
        || element.attr("hidden").is_some()
        || element
            .attr("aria-hidden")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        || element.attr("style").is_some_and(|value| {
            let value = value.to_ascii_lowercase().replace(' ', "");
            value.contains("display:none") || value.contains("visibility:hidden")
        })
}

fn clean(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn clean_code(value: &str) -> String {
    value
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .trim()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn links(head: &str, anchors: &str) -> Vec<String> {
        let html =
            format!("<html><head>{head}</head><body><main><p>Text</p>{anchors}</main></body>");
        let page = Url::parse("https://docs.example/guide/").unwrap();
        extract(&html, &page, 1).unwrap().links
    }

    #[test]
    fn nested_scopes_do_not_multiply_the_work() {
        let html = format!(
            "<body>{}{}",
            "<div class=content>".repeat(1_000),
            "<p>a".repeat(10_000)
        );
        let page = Url::parse("https://docs.example/").unwrap();
        let started = Instant::now();
        let extracted = extract(&html, &page, 1).unwrap();
        assert_eq!(extracted.blocks.len(), 10_000);
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    /// The content hash of a stored Page depends on what is taken from misnested tags like these.
    #[test]
    fn misnested_tags_keep_their_content() {
        let html = "<h2><ul>one <article><a href=x><nav><main class=content>two <p class=content>\
                    <article> </article>three <a class=content href=w></h2><p class=content>four";
        let page = Url::parse("https://docs.example/").unwrap();
        let extracted = extract(html, &page, 1).unwrap();
        assert_eq!(extracted.identity, "heading:2:one two three\nprose:four");
    }

    #[test]
    fn extraction_stops_at_its_deadline() {
        let page = Url::parse("https://docs.example/").unwrap();
        let html = "<main><p>Text</p></main>";
        assert_eq!(
            extract_until(Some(Instant::now()), html, &page, 1).unwrap_err(),
            "extraction_cpu_budget_exceeded"
        );
        let later = Instant::now() + std::time::Duration::from_secs(60);
        assert!(extract_until(Some(later), html, &page, 1).is_ok());
    }

    #[test]
    fn links_over_the_url_limit_are_dropped() {
        let long = "x".repeat(MAX_URL_BYTES);
        assert_eq!(
            links("", &format!("<a href='/{long}'>a</a><a href='/b'>b</a>")),
            ["https://docs.example/b"]
        );
        // Every relative link repeats the base; an absolute one does not need it.
        assert_eq!(
            links(
                &format!("<base href='/{long}/'>"),
                "<a href='a'>a</a><a href='/b'>b</a><a href='https://docs.example/c'>c</a>"
            ),
            ["https://docs.example/c"]
        );
    }

    #[test]
    fn links_of_one_page_are_bounded() {
        let anchors = |count: usize| {
            (0..count)
                .map(|index| format!("<a href={index}>"))
                .collect::<String>()
        };
        assert_eq!(links("", &anchors(MAX_LINKS + 10)).len(), MAX_LINKS);
        let base = format!("<base href='/{}/'>", "x".repeat(MAX_URL_BYTES / 2));
        let kept = links(&base, &anchors(MAX_LINK_BYTES / MAX_URL_BYTES * 3));
        let bytes = kept.iter().map(String::len).sum::<usize>();
        assert!(
            (MAX_LINK_BYTES / 2..=MAX_LINK_BYTES).contains(&bytes),
            "{bytes}"
        );
    }
}
