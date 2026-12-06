use anyhow::{bail, Context, Result};
use crossterm::{
    cursor::{Hide, MoveTo, Show},
    event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    execute, queue,
    style::{
        Attribute, Color, Print, ResetColor, SetAttribute, SetBackgroundColor, SetForegroundColor,
    },
    terminal::{self, Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen},
};
use rks_core::Core;
use serde_json::Value;
use std::{
    io::{self, IsTerminal, Write},
    ops::Range,
    time::{Duration, Instant},
};
use unicode_width::UnicodeWidthChar;

const LIMIT: usize = 100;
const HISTORY_LIMIT: usize = 100;
const DEBOUNCE: Duration = Duration::from_millis(150);

const HELP: &str = "Quick start
Select a note with arrows, then Enter to read.
Press Esc to return to the note list.

Browse and search
/          Type a title or path search
Ctrl-U     Clear the search while typing
Tab        Switch title/path and full-text search
Enter      Read the selected result
Esc        Finish typing a search
F5         Index external changes and refresh
Up/Down    Move through results
PgUp/PgDn  Move a page through results
Only the first 100 matches are shown; narrow the search.

Read and navigate
Up/Down    Scroll wrapped text
PgUp/PgDn  Scroll a page of text
Ctrl-F     Find literal, case-sensitive text in the current note
Ctrl-U     Clear the reader-find prompt while typing
F3         Next match (wraps around)
Shift-F3   Previous match (wraps around)
l          Outgoing links
b          Backlinks
Enter      Open a selected resolved link
Esc        Close the link list or return to browsing
Backspace  Previous note and reading position
Missing, ambiguous and external links are not opened.

Create and edit
n          New note: type a relative path ending in .md
Enter      Open the editor for the new note
Esc        Cancel the new-path prompt
e          Edit the selected or currently read note
Editing uses $EDITOR, or vi by default.
In vi: i to type; Esc, then :wq and Enter to save/return.

Trash and restore
d          Archive the selected or currently read note
Type yes and Enter to confirm; Esc cancels without archiving.
t          Browse recoverable trash
Enter      Restore the selected archive (existing notes are never overwritten)
Esc        Close trash and return to the underlying view

Help and recovery
F10        Open the top menus; arrows move, Enter chooses, Esc closes
F1         Open or close this help from any TUI view
F2         Reopen the latest error in this session
Errors scroll with arrows/Page keys; Enter or Esc closes.
Ctrl-Q/C   Quit the TUI (editor uses its own commands)
Unsaved recovery copies: their path is in error details.";

#[derive(Clone, Debug, PartialEq, Eq)]
struct Note {
    path: String,
    title: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HistoryEntry {
    note: Note,
    offset: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkKind {
    Outgoing,
    Backlinks,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LinkRow {
    label: String,
    status: String,
    resolved: Option<Note>,
}

#[derive(Debug)]
struct LinkPicker {
    kind: LinkKind,
    rows: Vec<LinkRow>,
    selected: usize,
    top: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TrashEntry {
    id: String,
    path: String,
    bytes: u64,
}

#[derive(Debug)]
struct TrashPicker {
    rows: Vec<TrashEntry>,
    selected: usize,
    top: usize,
}

#[derive(Debug)]
struct DeleteConfirm {
    path: String,
    input: String,
    scroll: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MenuAction {
    New,
    Edit,
    Trash,
    Recover,
    Quit,
    SearchVault,
    FindNote,
    FindNext,
    FindPrevious,
    Refresh,
    Read,
    BackToList,
    Links,
    Backlinks,
    PreviousNote,
    KeyboardHelp,
    LastError,
}

#[derive(Debug)]
struct MenuState {
    menu: usize,
    item: usize,
    top: usize,
}

const MENU_NAMES: [&str; 4] = ["Notes", "Search", "View", "Help"];
const MENU_X: [u16; 4] = [6, 13, 21, 27];
const NOTES_MENU: [(&str, MenuAction); 5] = [
    ("New", MenuAction::New),
    ("Edit", MenuAction::Edit),
    ("Trash note", MenuAction::Trash),
    ("Recover trash", MenuAction::Recover),
    ("Quit", MenuAction::Quit),
];
const SEARCH_MENU: [(&str, MenuAction); 5] = [
    ("Search vault", MenuAction::SearchVault),
    ("Find in note", MenuAction::FindNote),
    ("Next", MenuAction::FindNext),
    ("Previous", MenuAction::FindPrevious),
    ("Refresh index", MenuAction::Refresh),
];
const VIEW_MENU: [(&str, MenuAction); 5] = [
    ("Read selected", MenuAction::Read),
    ("Back to list", MenuAction::BackToList),
    ("Links", MenuAction::Links),
    ("Backlinks", MenuAction::Backlinks),
    ("Previous note", MenuAction::PreviousNote),
];
const HELP_MENU: [(&str, MenuAction); 2] = [
    ("Keyboard help", MenuAction::KeyboardHelp),
    ("Last error", MenuAction::LastError),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Focus {
    Browser,
    Reader,
}

#[derive(Debug)]
struct ErrorDetails {
    text: String,
    scroll: usize,
}

#[derive(Debug)]
struct State {
    notes: Vec<Note>,
    selected: usize,
    list_top: usize,
    preview: String,
    preview_rows: Vec<Range<usize>>,
    preview_width: usize,
    preview_anchor: Option<usize>,
    preview_scroll: usize,
    find_term: String,
    find_prompt: Option<String>,
    find_hit: Option<Range<usize>>,
    query: String,
    content_search: bool,
    editing_search: bool,
    new_path: Option<String>,
    focus: Focus,
    reader: Option<Note>,
    history: Vec<HistoryEntry>,
    links: Option<LinkPicker>,
    trash: Option<TrashPicker>,
    delete_confirm: Option<DeleteConfirm>,
    status: String,
    last_error: Option<String>,
    details: Option<ErrorDetails>,
    help_scroll: Option<usize>,
    menu: Option<MenuState>,
    dirty_since: Option<Instant>,
}

impl State {
    fn new() -> Self {
        Self {
            notes: Vec::new(),
            selected: 0,
            list_top: 0,
            preview: String::new(),
            preview_rows: Vec::new(),
            preview_width: 0,
            preview_anchor: None,
            preview_scroll: 0,
            find_term: String::new(),
            find_prompt: None,
            find_hit: None,
            query: String::new(),
            content_search: false,
            editing_search: false,
            new_path: None,
            focus: Focus::Browser,
            reader: None,
            history: Vec::new(),
            links: None,
            trash: None,
            delete_confirm: None,
            status: String::new(),
            last_error: None,
            details: None,
            help_scroll: None,
            menu: None,
            dirty_since: None,
        }
    }

    fn replace_notes(&mut self, notes: Vec<Note>) {
        self.notes = notes;
        self.selected = self.selected.min(self.notes.len().saturating_sub(1));
        self.list_top = self.list_top.min(self.selected);
    }

    fn move_selection(&mut self, delta: isize, rows: usize) {
        if self.notes.is_empty() {
            self.selected = 0;
            self.list_top = 0;
            return;
        }
        self.selected = self
            .selected
            .saturating_add_signed(delta)
            .min(self.notes.len() - 1);
        if self.selected < self.list_top {
            self.list_top = self.selected;
        } else if rows > 0 && self.selected >= self.list_top.saturating_add(rows) {
            self.list_top = self.selected + 1 - rows;
        }
        self.preview_scroll = 0;
    }

    fn report_error(&mut self, message: String) {
        self.status = sanitize(&message);
        self.last_error = Some(self.status.clone());
        self.open_error();
    }

    fn open_error(&mut self) {
        if let Some(text) = &self.last_error {
            self.details = Some(ErrorDetails {
                text: text.clone(),
                scroll: 0,
            });
        } else {
            self.status = "No error recorded in this session".into();
        }
    }

    fn set_preview(&mut self, text: String) {
        self.preview = text;
        self.preview_width = 0;
        self.find_prompt = None;
        self.find_hit = None;
    }

    fn reading_offset(&self) -> usize {
        self.preview_rows
            .get(self.preview_scroll)
            .map_or(0, |row| row.start)
    }

    fn layout_preview(&mut self, width: usize) {
        let width = width.max(2);
        if self.preview_width == width && self.preview_anchor.is_none() {
            return;
        }
        let anchor = self
            .preview_anchor
            .take()
            .or_else(|| (self.preview_width != 0).then(|| self.reading_offset()));
        self.preview_rows = wrap_rows(&self.preview, width);
        self.preview_width = width;
        if let Some(offset) = anchor {
            self.preview_scroll = self
                .preview_rows
                .partition_point(|row| row.start <= offset)
                .saturating_sub(1);
        }
    }

    fn scroll_preview(&mut self, delta: isize, rows: usize) {
        let last = self.preview_rows.len().saturating_sub(rows);
        self.preview_scroll = self.preview_scroll.saturating_add_signed(delta).min(last);
    }

    fn clamp_view(&mut self, rows: usize) {
        self.selected = self.selected.min(self.notes.len().saturating_sub(1));
        self.list_top = self.list_top.min(self.selected);
        if rows > 0 && self.selected >= self.list_top.saturating_add(rows) {
            self.list_top = self.selected + 1 - rows;
        }
        self.preview_scroll = self
            .preview_scroll
            .min(self.preview_rows.len().saturating_sub(rows));
        if let Some(picker) = &mut self.links {
            picker.selected = picker.selected.min(picker.rows.len().saturating_sub(1));
            picker.top = picker.top.min(picker.selected);
            if rows > 0 && picker.selected >= picker.top.saturating_add(rows) {
                picker.top = picker.selected + 1 - rows;
            }
        }
        if let Some(picker) = &mut self.trash {
            picker.selected = picker.selected.min(picker.rows.len().saturating_sub(1));
            picker.top = picker.top.min(picker.selected);
            if rows > 0 && picker.selected >= picker.top.saturating_add(rows) {
                picker.top = picker.selected + 1 - rows;
            }
        }
        if let Some(menu) = &mut self.menu {
            let count = menu_items(menu.menu).len();
            menu.item = menu.item.min(count.saturating_sub(1));
            menu.top = menu.top.min(menu.item);
            if rows > 0 && menu.item >= menu.top.saturating_add(rows) {
                menu.top = menu.item + 1 - rows;
            }
        }
    }

    fn select_path(&mut self, path: &str) -> bool {
        let Some(index) = self.notes.iter().position(|note| note.path == path) else {
            return false;
        };
        self.selected = index;
        self.list_top = self.list_top.min(index);
        true
    }

    fn push_history(&mut self, note: Note, offset: usize) {
        if self.history.len() == HISTORY_LIMIT {
            self.history.remove(0);
        }
        self.history.push(HistoryEntry { note, offset });
    }
}

struct TerminalGuard {
    alternate: bool,
    raw: bool,
}

impl TerminalGuard {
    fn enter() -> Result<Self> {
        if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
            bail!("the TUI requires an interactive terminal");
        }
        let mut guard = Self {
            alternate: false,
            raw: false,
        };
        guard.resume()?;
        Ok(guard)
    }

    fn suspend(&mut self) -> Result<()> {
        let screen_result = if self.alternate {
            match execute!(
                io::stdout(),
                SetAttribute(Attribute::Reset),
                ResetColor,
                Show,
                LeaveAlternateScreen
            ) {
                Ok(()) => {
                    self.alternate = false;
                    Ok(())
                }
                Err(error) => Err(error).context("leave full-screen mode"),
            }
        } else {
            Ok(())
        };
        let raw_result = if self.raw {
            match terminal::disable_raw_mode() {
                Ok(()) => {
                    self.raw = false;
                    Ok(())
                }
                Err(error) => Err(error).context("disable terminal raw mode"),
            }
        } else {
            Ok(())
        };
        screen_result.and(raw_result)
    }

    fn resume(&mut self) -> Result<()> {
        if !self.raw {
            terminal::enable_raw_mode().context("enable terminal raw mode")?;
            self.raw = true;
        }
        if !self.alternate {
            self.alternate = true;
            execute!(io::stdout(), EnterAlternateScreen, Hide).context("enter full-screen mode")?;
        }
        Ok(())
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        if self.alternate {
            let _ = execute!(
                io::stdout(),
                SetAttribute(Attribute::Reset),
                ResetColor,
                Show,
                LeaveAlternateScreen
            );
        }
        if self.raw {
            let _ = terminal::disable_raw_mode();
        }
    }
}

pub fn run(core: &mut Core) -> Result<()> {
    let mut terminal = TerminalGuard::enter()?;
    let mut state = State::new();
    refresh(core, &mut state);
    let mut redraw = true;

    loop {
        let (width, height) = terminal::size()?;
        let content_width = if state.focus == Focus::Reader {
            width.saturating_sub(2)
        } else {
            width.saturating_sub((width / 3).max(20) + 2)
        };
        if width >= 50 && height >= 8 {
            if let Some(scroll) = &mut state.help_scroll {
                let count = wrap_rows(HELP, usize::from(width.saturating_sub(2))).len();
                *scroll = (*scroll).min(count.saturating_sub(usize::from(height - 5)));
            }
            if let Some(details) = &mut state.details {
                let count = wrap_rows(&details.text, usize::from(width.saturating_sub(2))).len();
                details.scroll = details
                    .scroll
                    .min(count.saturating_sub(usize::from(height - 5)));
            }
            if let Some(confirm) = &mut state.delete_confirm {
                let text = format!("Move {} to recoverable trash?", confirm.path);
                let count = wrap_rows(&text, usize::from(width.saturating_sub(2))).len();
                confirm.scroll = confirm
                    .scroll
                    .min(count.saturating_sub(usize::from(height - 6)));
            }
            state.layout_preview(usize::from(content_width));
            state.clamp_view(usize::from(height.saturating_sub(5)));
        }
        if redraw {
            render(&state, width, height)?;
            redraw = false;
        }
        let timeout = state
            .dirty_since
            .map(|when| DEBOUNCE.saturating_sub(when.elapsed()))
            .unwrap_or(Duration::from_secs(3600));
        if event::poll(timeout)? {
            match event::read()? {
                Event::Key(key) if key.kind != KeyEventKind::Release => {
                    redraw = true;
                    if handle_key(core, &mut state, &mut terminal, key, height)? {
                        break;
                    }
                }
                Event::Resize(_, _) => redraw = true,
                _ => {}
            }
        }
        if state
            .dirty_since
            .is_some_and(|when| when.elapsed() >= DEBOUNCE)
        {
            state.dirty_since = None;
            refresh(core, &mut state);
            redraw = true;
        }
    }
    Ok(())
}

fn handle_key(
    core: &mut Core,
    state: &mut State,
    terminal: &mut TerminalGuard,
    key: KeyEvent,
    height: u16,
) -> Result<bool> {
    if key.modifiers.contains(KeyModifiers::CONTROL) && matches!(key.code, KeyCode::Char('q' | 'c'))
    {
        return Ok(true);
    }
    let page = usize::from(height.saturating_sub(5)).max(1);
    if key.code == KeyCode::F(1) {
        state.help_scroll = if state.help_scroll.is_some() {
            None
        } else {
            Some(0)
        };
        return Ok(false);
    }
    if let Some(scroll) = &mut state.help_scroll {
        match key.code {
            KeyCode::Esc | KeyCode::Enter => state.help_scroll = None,
            KeyCode::Up => *scroll = scroll.saturating_sub(1),
            KeyCode::Down => *scroll = scroll.saturating_add(1),
            KeyCode::PageUp => *scroll = scroll.saturating_sub(page),
            KeyCode::PageDown => *scroll = scroll.saturating_add(page),
            KeyCode::Home => *scroll = 0,
            KeyCode::End => *scroll = usize::MAX,
            _ => {}
        }
        return Ok(false);
    }
    if key.code == KeyCode::F(2) {
        state.open_error();
        return Ok(false);
    }
    if let Some(details) = &mut state.details {
        match key.code {
            KeyCode::Esc | KeyCode::Enter => state.details = None,
            KeyCode::Up => details.scroll = details.scroll.saturating_sub(1),
            KeyCode::Down => details.scroll = details.scroll.saturating_add(1),
            KeyCode::PageUp => details.scroll = details.scroll.saturating_sub(page),
            KeyCode::PageDown => details.scroll = details.scroll.saturating_add(page),
            KeyCode::Home => details.scroll = 0,
            KeyCode::End => details.scroll = usize::MAX,
            _ => {}
        }
        return Ok(false);
    }
    if state.find_prompt.is_some() {
        match key.code {
            KeyCode::Esc => state.find_prompt = None,
            KeyCode::Char('u') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                state.find_prompt.as_mut().unwrap().clear();
            }
            KeyCode::Backspace => {
                state.find_prompt.as_mut().unwrap().pop();
            }
            KeyCode::Char(c) if !c.is_control() => state.find_prompt.as_mut().unwrap().push(c),
            KeyCode::Enter => {
                let term = state.find_prompt.take().unwrap();
                commit_find(state, term);
            }
            _ => {}
        }
        return Ok(false);
    }
    if state.delete_confirm.is_some() {
        match key.code {
            KeyCode::Esc => {
                state.delete_confirm = None;
                state.status = "Archive cancelled".into();
            }
            KeyCode::Backspace => {
                state.delete_confirm.as_mut().unwrap().input.pop();
            }
            KeyCode::Char(c) if !c.is_control() => {
                state.delete_confirm.as_mut().unwrap().input.push(c)
            }
            KeyCode::Up => {
                let confirm = state.delete_confirm.as_mut().unwrap();
                confirm.scroll = confirm.scroll.saturating_sub(1);
            }
            KeyCode::Down => {
                let confirm = state.delete_confirm.as_mut().unwrap();
                confirm.scroll = confirm.scroll.saturating_add(1);
            }
            KeyCode::PageUp => {
                let confirm = state.delete_confirm.as_mut().unwrap();
                confirm.scroll = confirm.scroll.saturating_sub(page);
            }
            KeyCode::PageDown => {
                let confirm = state.delete_confirm.as_mut().unwrap();
                confirm.scroll = confirm.scroll.saturating_add(page);
            }
            KeyCode::Enter => {
                if state
                    .delete_confirm
                    .as_ref()
                    .is_some_and(|confirm| confirm.input == "yes")
                {
                    archive_current(core, state);
                } else {
                    state.status = "Type yes and press Enter to archive, or Esc to cancel".into();
                }
            }
            _ => {}
        }
        return Ok(false);
    }
    if state.trash.is_some() {
        match key.code {
            KeyCode::Esc => state.trash = None,
            KeyCode::Up => move_trash(state, -1, page),
            KeyCode::Down => move_trash(state, 1, page),
            KeyCode::PageUp => move_trash(state, -(page.min(isize::MAX as usize) as isize), page),
            KeyCode::PageDown => move_trash(state, page.min(isize::MAX as usize) as isize, page),
            KeyCode::Enter => restore_selected(core, state),
            _ => {}
        }
        return Ok(false);
    }
    if state.links.is_some() {
        match key.code {
            KeyCode::Esc => state.links = None,
            KeyCode::Up => move_link(state, -1, page),
            KeyCode::Down => move_link(state, 1, page),
            KeyCode::PageUp => move_link(state, -(page.min(isize::MAX as usize) as isize), page),
            KeyCode::PageDown => move_link(state, page.min(isize::MAX as usize) as isize, page),
            KeyCode::Enter => open_selected_link(core, state),
            _ => {}
        }
        return Ok(false);
    }
    if state.new_path.is_some() {
        match key.code {
            KeyCode::Esc => {
                state.new_path = None;
                state.status = "New note cancelled".into();
            }
            KeyCode::Backspace => {
                state.new_path.as_mut().unwrap().pop();
            }
            KeyCode::Char(c) if !c.is_control() => state.new_path.as_mut().unwrap().push(c),
            KeyCode::Enter => {
                let path = state.new_path.take().unwrap().trim().to_owned();
                if path.is_empty() {
                    state.status = "New note cancelled: path is empty".into();
                } else {
                    edit(core, state, terminal, &path, true)?;
                }
            }
            _ => {}
        }
        return Ok(false);
    }
    if state.editing_search {
        match key.code {
            KeyCode::Esc => state.editing_search = false,
            KeyCode::Char('u') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                state.query.clear();
                state.dirty_since = Some(Instant::now());
            }
            KeyCode::Backspace => {
                state.query.pop();
                state.dirty_since = Some(Instant::now());
            }
            KeyCode::Char(c) if !c.is_control() => {
                state.query.push(c);
                state.dirty_since = Some(Instant::now());
            }
            KeyCode::Enter if !state.notes.is_empty() => {
                state.editing_search = false;
                enter_reader(core, state);
            }
            KeyCode::Tab => toggle_search(state),
            KeyCode::F(5) => reindex(core, state),
            _ => {}
        }
        return Ok(false);
    }
    if state.menu.is_some() {
        match key.code {
            KeyCode::F(10) | KeyCode::Esc => state.menu = None,
            KeyCode::Left => switch_menu(state, -1),
            KeyCode::Right => switch_menu(state, 1),
            KeyCode::Up => move_menu_item(state, -1, page),
            KeyCode::Down => move_menu_item(state, 1, page),
            KeyCode::Enter => return dispatch_menu(core, state, terminal),
            _ => {}
        }
        return Ok(false);
    }
    if key.code == KeyCode::F(10) {
        state.menu = Some(MenuState {
            menu: 0,
            item: 0,
            top: 0,
        });
        return Ok(false);
    }
    match key.code {
        KeyCode::Char('f')
            if state.focus == Focus::Reader && key.modifiers.contains(KeyModifiers::CONTROL) =>
        {
            state.find_prompt = Some(String::new());
        }
        KeyCode::F(3) if state.focus == Focus::Reader => {
            repeat_find(state, key.modifiers.contains(KeyModifiers::SHIFT));
        }
        KeyCode::Esc if state.focus == Focus::Reader => leave_reader(core, state),
        KeyCode::Backspace if state.focus == Focus::Reader => go_back(core, state),
        KeyCode::Char('n') => {
            if state.focus == Focus::Reader {
                leave_reader(core, state);
            }
            state.new_path = Some(String::new());
        }
        KeyCode::Char('e') => {
            if let Some(path) = current_note(state).map(|note| note.path.clone()) {
                edit(core, state, terminal, &path, false)?;
            }
        }
        KeyCode::Char('d') => {
            if let Some(path) = current_note(state).map(|note| note.path.clone()) {
                state.delete_confirm = Some(DeleteConfirm {
                    path,
                    input: String::new(),
                    scroll: 0,
                });
            }
        }
        KeyCode::Char('t') => open_trash(core, state),
        KeyCode::Char('l') if state.focus == Focus::Reader => {
            show_links(core, state, LinkKind::Outgoing)
        }
        KeyCode::Char('b') if state.focus == Focus::Reader => {
            show_links(core, state, LinkKind::Backlinks)
        }
        KeyCode::Char('/') if state.focus == Focus::Browser => state.editing_search = true,
        KeyCode::Tab => toggle_search(state),
        KeyCode::F(5) => reindex(core, state),
        KeyCode::Enter if state.focus == Focus::Browser && !state.notes.is_empty() => {
            enter_reader(core, state)
        }
        KeyCode::Up if state.focus == Focus::Browser => select(core, state, -1, page),
        KeyCode::Down if state.focus == Focus::Browser => select(core, state, 1, page),
        KeyCode::PageUp if state.focus == Focus::Browser => {
            select(core, state, -(page.min(isize::MAX as usize) as isize), page)
        }
        KeyCode::PageDown if state.focus == Focus::Browser => {
            select(core, state, page.min(isize::MAX as usize) as isize, page)
        }
        KeyCode::Up if state.focus == Focus::Reader => state.scroll_preview(-1, page),
        KeyCode::Down if state.focus == Focus::Reader => state.scroll_preview(1, page),
        KeyCode::PageUp if state.focus == Focus::Reader => {
            state.scroll_preview(-(page.min(isize::MAX as usize) as isize), page)
        }
        KeyCode::PageDown if state.focus == Focus::Reader => {
            state.scroll_preview(page.min(isize::MAX as usize) as isize, page)
        }
        _ => {}
    }
    Ok(false)
}

fn menu_items(menu: usize) -> &'static [(&'static str, MenuAction)] {
    match menu {
        0 => &NOTES_MENU,
        1 => &SEARCH_MENU,
        2 => &VIEW_MENU,
        _ => &HELP_MENU,
    }
}

fn menu_enabled(state: &State, action: MenuAction) -> bool {
    match action {
        MenuAction::New | MenuAction::Recover | MenuAction::Quit | MenuAction::Refresh => true,
        MenuAction::Edit | MenuAction::Trash => current_note(state).is_some(),
        MenuAction::SearchVault | MenuAction::Read => {
            state.focus == Focus::Browser && (action != MenuAction::Read || !state.notes.is_empty())
        }
        MenuAction::FindNote
        | MenuAction::BackToList
        | MenuAction::Links
        | MenuAction::Backlinks => state.focus == Focus::Reader,
        MenuAction::FindNext | MenuAction::FindPrevious => {
            state.focus == Focus::Reader && !state.find_term.is_empty()
        }
        MenuAction::PreviousNote => state.focus == Focus::Reader && !state.history.is_empty(),
        MenuAction::KeyboardHelp => true,
        MenuAction::LastError => state.last_error.is_some(),
    }
}

fn switch_menu(state: &mut State, delta: isize) {
    let Some(menu) = &mut state.menu else {
        return;
    };
    menu.menu = if delta < 0 {
        (menu.menu + MENU_NAMES.len() - 1) % MENU_NAMES.len()
    } else {
        (menu.menu + 1) % MENU_NAMES.len()
    };
    menu.item = 0;
    menu.top = 0;
}

fn move_menu_item(state: &mut State, delta: isize, rows: usize) {
    let Some(menu) = &mut state.menu else {
        return;
    };
    let count = menu_items(menu.menu).len();
    menu.item = menu
        .item
        .saturating_add_signed(delta)
        .min(count.saturating_sub(1));
    if menu.item < menu.top {
        menu.top = menu.item;
    } else if rows > 0 && menu.item >= menu.top.saturating_add(rows) {
        menu.top = menu.item + 1 - rows;
    }
}

fn dispatch_menu(core: &mut Core, state: &mut State, terminal: &mut TerminalGuard) -> Result<bool> {
    let Some(menu) = &state.menu else {
        return Ok(false);
    };
    let (label, action) = menu_items(menu.menu)[menu.item];
    if !menu_enabled(state, action) {
        state.status = format!("{label} is unavailable in this view");
        return Ok(false);
    }
    state.menu = None;
    match action {
        MenuAction::New => {
            if state.focus == Focus::Reader {
                leave_reader(core, state);
            }
            state.new_path = Some(String::new());
        }
        MenuAction::Edit => {
            if let Some(path) = current_note(state).map(|note| note.path.clone()) {
                edit(core, state, terminal, &path, false)?;
            }
        }
        MenuAction::Trash => {
            if let Some(path) = current_note(state).map(|note| note.path.clone()) {
                state.delete_confirm = Some(DeleteConfirm {
                    path,
                    input: String::new(),
                    scroll: 0,
                });
            }
        }
        MenuAction::Recover => open_trash(core, state),
        MenuAction::Quit => return Ok(true),
        MenuAction::SearchVault => state.editing_search = true,
        MenuAction::FindNote => state.find_prompt = Some(String::new()),
        MenuAction::FindNext => repeat_find(state, false),
        MenuAction::FindPrevious => repeat_find(state, true),
        MenuAction::Refresh => reindex(core, state),
        MenuAction::Read => enter_reader(core, state),
        MenuAction::BackToList => leave_reader(core, state),
        MenuAction::Links => show_links(core, state, LinkKind::Outgoing),
        MenuAction::Backlinks => show_links(core, state, LinkKind::Backlinks),
        MenuAction::PreviousNote => go_back(core, state),
        MenuAction::KeyboardHelp => state.help_scroll = Some(0),
        MenuAction::LastError => state.open_error(),
    }
    Ok(false)
}

fn current_note(state: &State) -> Option<&Note> {
    if state.focus == Focus::Reader {
        state.reader.as_ref()
    } else {
        state.notes.get(state.selected)
    }
}

fn commit_find(state: &mut State, term: String) {
    if term.is_empty() {
        state.status = "Reader find needs text".into();
        return;
    }
    state.find_term = term;
    let start = state.reading_offset();
    apply_find(state, false, start);
}

fn repeat_find(state: &mut State, previous: bool) {
    if state.find_term.is_empty() {
        state.status = "Press Ctrl-F to set reader find text".into();
        return;
    }
    let start = if previous {
        state
            .find_hit
            .as_ref()
            .map_or_else(|| state.reading_offset(), |hit| hit.start)
    } else {
        state
            .find_hit
            .as_ref()
            .map_or_else(|| state.reading_offset(), |hit| hit.end)
    };
    apply_find(state, previous, start);
}

fn apply_find(state: &mut State, previous: bool, start: usize) {
    let result = if previous {
        find_backward(&state.preview, &state.find_term, start)
    } else {
        find_forward(&state.preview, &state.find_term, start)
    };
    if let Some((hit, wrapped)) = result {
        state.preview_scroll = state
            .preview_rows
            .iter()
            .position(|row| row.start <= hit.start && hit.start < row.end)
            .unwrap_or(0);
        state.find_hit = Some(hit);
        state.status = if wrapped {
            "Reader find wrapped".into()
        } else {
            "Reader match found".into()
        };
    } else {
        state.find_hit = None;
        state.status = format!("No case-sensitive match for {}", state.find_term);
    }
}

fn find_forward(text: &str, term: &str, start: usize) -> Option<(Range<usize>, bool)> {
    if term.is_empty() {
        return None;
    }
    let start = ceil_char_boundary(text, start.min(text.len()));
    if let Some(relative) = text[start..].find(term) {
        let found = start + relative;
        return Some((found..found + term.len(), false));
    }
    text.find(term).map(|found| {
        let end = found + term.len();
        (found..end, true)
    })
}

fn find_backward(text: &str, term: &str, start: usize) -> Option<(Range<usize>, bool)> {
    if term.is_empty() {
        return None;
    }
    let start = floor_char_boundary(text, start.min(text.len()));
    if let Some(found) = text[..start].rfind(term) {
        return Some((found..found + term.len(), false));
    }
    text.rfind(term).map(|found| {
        let end = found + term.len();
        (found..end, true)
    })
}

fn ceil_char_boundary(text: &str, mut offset: usize) -> usize {
    while offset < text.len() && !text.is_char_boundary(offset) {
        offset += 1;
    }
    offset
}

fn floor_char_boundary(text: &str, mut offset: usize) -> usize {
    while offset > 0 && !text.is_char_boundary(offset) {
        offset -= 1;
    }
    offset
}

fn enter_reader(core: &Core, state: &mut State) {
    let Some(note) = state.notes.get(state.selected).cloned() else {
        return;
    };
    state.history.clear();
    open_reader(core, state, note, false);
}

fn open_reader(core: &Core, state: &mut State, note: Note, remember: bool) {
    match core.read_note(&note.path) {
        Ok(text) => {
            if remember {
                if let Some(current) = state.reader.clone() {
                    state.push_history(current, state.reading_offset());
                }
            }
            state.reader = Some(note);
            state.set_preview(sanitize(&text));
            state.preview_scroll = 0;
            state.focus = Focus::Reader;
            state.links = None;
        }
        Err(error) => state.report_error(format!("Error reading {}: {error}", note.path)),
    }
}

fn leave_reader(core: &Core, state: &mut State) {
    state.focus = Focus::Browser;
    state.reader = None;
    state.history.clear();
    state.links = None;
    state.preview_scroll = 0;
    read_selected(core, state);
}

fn go_back(core: &Core, state: &mut State) {
    let Some(previous) = state.history.last().cloned() else {
        state.status = "No previous note".into();
        return;
    };
    match core.read_note(&previous.note.path) {
        Ok(text) => {
            state.history.pop();
            state.reader = Some(previous.note);
            state.set_preview(sanitize(&text));
            state.preview_anchor = Some(previous.offset);
        }
        Err(error) => {
            state.report_error(format!("Error reading {}: {error}", previous.note.path));
        }
    }
}

fn show_links(core: &Core, state: &mut State, kind: LinkKind) {
    let Some(path) = state.reader.as_ref().map(|note| note.path.clone()) else {
        return;
    };
    let result = match kind {
        LinkKind::Outgoing => core.note_links(&path, LIMIT),
        LinkKind::Backlinks => core.note_backlinks(&path, LIMIT),
    };
    match result.and_then(|value| parse_links(value, kind)) {
        Ok(rows) => {
            state.status = format!("{} link(s), up to {LIMIT} shown", rows.len());
            state.links = Some(LinkPicker {
                kind,
                rows,
                selected: 0,
                top: 0,
            });
        }
        Err(error) => state.report_error(format!("Error: {error}")),
    }
}

fn parse_links(value: Value, kind: LinkKind) -> Result<Vec<LinkRow>> {
    let rows = value.as_array().context("unexpected link-list response")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let status = row.get("status")?.as_str()?.to_owned();
            let path = match kind {
                LinkKind::Outgoing => row.get("resolved_path").and_then(Value::as_str),
                LinkKind::Backlinks if status == "resolved" => {
                    row.get("path").and_then(Value::as_str)
                }
                LinkKind::Backlinks => None,
            };
            let label = match kind {
                LinkKind::Outgoing => row
                    .get("alias")
                    .and_then(Value::as_str)
                    .filter(|alias| !alias.is_empty())
                    .or_else(|| row.get("target").and_then(Value::as_str)),
                LinkKind::Backlinks => row
                    .get("title")
                    .and_then(Value::as_str)
                    .or_else(|| row.get("path").and_then(Value::as_str)),
            }?
            .to_owned();
            let resolved = path.map(|path| Note {
                path: path.to_owned(),
                title: label.clone(),
            });
            Some(LinkRow {
                label,
                status,
                resolved,
            })
        })
        .take(LIMIT)
        .collect())
}

fn move_link(state: &mut State, delta: isize, rows: usize) {
    let Some(picker) = &mut state.links else {
        return;
    };
    if picker.rows.is_empty() {
        return;
    }
    picker.selected = picker
        .selected
        .saturating_add_signed(delta)
        .min(picker.rows.len() - 1);
    if picker.selected < picker.top {
        picker.top = picker.selected;
    } else if rows > 0 && picker.selected >= picker.top.saturating_add(rows) {
        picker.top = picker.selected + 1 - rows;
    }
}

fn open_selected_link(core: &Core, state: &mut State) {
    let Some(row) = state
        .links
        .as_ref()
        .and_then(|picker| picker.rows.get(picker.selected))
        .cloned()
    else {
        return;
    };
    if row.status != "resolved" {
        state.status = format!("Cannot open {} link: {}", row.status, row.label);
    } else if let Some(note) = row.resolved {
        open_reader(core, state, note, true);
    } else {
        state.status = format!("Cannot open link without a resolved note: {}", row.label);
    }
}

fn archive_current(core: &mut Core, state: &mut State) {
    let Some(confirm) = state.delete_confirm.take() else {
        return;
    };
    let path = confirm.path;
    let deleting_reader = state.reader.as_ref().is_some_and(|note| note.path == path);
    match core.trash_note(&path) {
        Ok(value) => {
            if deleting_reader {
                state.focus = Focus::Browser;
                state.reader = None;
                state.history.clear();
                state.links = None;
                state.preview_scroll = 0;
                state.set_preview(String::new());
            }
            refresh(core, state);
            let id = value
                .get("trash_id")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            state.status = format!("Archived {path} as {id}");
        }
        Err(error) => state.report_error(format!("Error archiving {path}: {error:#}")),
    }
}

fn open_trash(core: &Core, state: &mut State) {
    match core.list_trash(LIMIT).and_then(parse_trash) {
        Ok(rows) => {
            state.status = format!("{} trash entries, up to {LIMIT} shown", rows.len());
            state.trash = Some(TrashPicker {
                rows,
                selected: 0,
                top: 0,
            });
        }
        Err(error) => state.report_error(format!("Error listing trash: {error:#}")),
    }
}

fn parse_trash(value: Value) -> Result<Vec<TrashEntry>> {
    let rows = value.as_array().context("unexpected trash-list response")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            Some(TrashEntry {
                id: row.get("trash_id")?.as_str()?.to_owned(),
                path: row.get("path")?.as_str()?.to_owned(),
                bytes: row.get("bytes")?.as_u64()?,
            })
        })
        .take(LIMIT)
        .collect())
}

fn move_trash(state: &mut State, delta: isize, rows: usize) {
    let Some(picker) = &mut state.trash else {
        return;
    };
    if picker.rows.is_empty() {
        return;
    }
    picker.selected = picker
        .selected
        .saturating_add_signed(delta)
        .min(picker.rows.len() - 1);
    if picker.selected < picker.top {
        picker.top = picker.selected;
    } else if rows > 0 && picker.selected >= picker.top.saturating_add(rows) {
        picker.top = picker.selected + 1 - rows;
    }
}

fn restore_selected(core: &mut Core, state: &mut State) {
    let Some(entry) = state
        .trash
        .as_ref()
        .and_then(|picker| picker.rows.get(picker.selected))
        .cloned()
    else {
        return;
    };
    match core.restore_note(&entry.id) {
        Ok(_) => {
            state.trash = None;
            refresh(core, state);
            let remember = state.focus == Focus::Reader;
            if !remember {
                state.select_path(&entry.path);
            }
            open_reader(
                core,
                state,
                Note {
                    path: entry.path.clone(),
                    title: entry.path.clone(),
                },
                remember,
            );
            if state
                .reader
                .as_ref()
                .is_some_and(|note| note.path == entry.path)
            {
                state.status = format!("Restored {} from {}", entry.path, entry.id);
            }
        }
        Err(error) => state.report_error(format!(
            "Error restoring {} from {}: {error:#}",
            entry.path, entry.id
        )),
    }
}

fn edit(
    core: &mut Core,
    state: &mut State,
    terminal: &mut TerminalGuard,
    path: &str,
    create: bool,
) -> Result<()> {
    let reader_edit = state.focus == Focus::Reader;
    terminal.suspend()?;
    let edit_result = crate::edit_note(core, path, create);
    terminal.resume().context("restore TUI after editor")?;
    match edit_result {
        Ok(_) => {
            refresh(core, state);
            if state.status.starts_with("Error:") {
                state.report_error(format!("Saved {path}; refresh failed: {}", state.status));
                return Ok(());
            }
            if reader_edit {
                state.select_path(path);
                match core.read_note(path) {
                    Ok(text) => {
                        state.set_preview(sanitize(&text));
                        state.status = format!("Saved {path}");
                    }
                    Err(error) => {
                        state.report_error(format!("Saved {path}; reread failed: {error}"))
                    }
                }
                return Ok(());
            }
            if create && !state.select_path(path) {
                state.query.clear();
                state.dirty_since = None;
                refresh(core, state);
                if state.status.starts_with("Error:") {
                    state.report_error(format!("Saved {path}; refresh failed: {}", state.status));
                    return Ok(());
                }
            }
            if state.select_path(path) {
                read_selected(core, state);
                state.status = format!("Saved {path}");
            } else {
                state.status = format!(
                    "Saved {path}; outside current results (only the first {LIMIT} are shown)"
                );
            }
        }
        Err(error) => state.report_error(format!("Error: {error:#}")),
    }
    Ok(())
}

fn toggle_search(state: &mut State) {
    state.content_search = !state.content_search;
    state.dirty_since = Some(Instant::now());
}

fn select(core: &Core, state: &mut State, delta: isize, rows: usize) {
    let old = state.selected;
    state.move_selection(delta, rows);
    if state.selected != old {
        read_selected(core, state);
    }
}

fn reindex(core: &mut Core, state: &mut State) {
    match core.index() {
        Ok(_) => {
            refresh(core, state);
            if !state.status.starts_with("Error:") {
                if let Some(note) = state.reader.as_ref() {
                    match core.read_note(&note.path) {
                        Ok(text) => {
                            state.set_preview(sanitize(&text));
                            state.status = "Index refreshed".into();
                        }
                        Err(error) => {
                            state.report_error(format!("Error reading {}: {error}", note.path))
                        }
                    }
                } else {
                    state.status = "Index refreshed".into();
                }
            }
        }
        Err(error) => state.report_error(format!("Error: {error}")),
    }
}

fn refresh(core: &Core, state: &mut State) {
    let result = if state.query.trim().is_empty() {
        core.notes(LIMIT, 0)
    } else if state.content_search {
        core.search(&state.query, LIMIT)
    } else {
        core.find_notes(&state.query, LIMIT)
    };
    match result.and_then(parse_notes) {
        Ok(notes) => {
            state.replace_notes(notes);
            state.status = format!("{} note(s), up to {} shown", state.notes.len(), LIMIT);
            if state.focus == Focus::Browser {
                state.preview_scroll = 0;
                read_selected(core, state);
            }
        }
        Err(error) => state.report_error(format!("Error: {error}")),
    }
}

fn parse_notes(value: Value) -> Result<Vec<Note>> {
    let rows = value
        .as_array()
        .or_else(|| value.get("results").and_then(Value::as_array))
        .context("unexpected note-list response")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let path = row.get("path")?.as_str()?.to_owned();
            let title = row
                .get("title")
                .and_then(Value::as_str)
                .filter(|title| !title.is_empty())
                .unwrap_or(&path)
                .to_owned();
            Some(Note { path, title })
        })
        .take(LIMIT)
        .collect())
}

fn read_selected(core: &Core, state: &mut State) {
    let Some(note) = state.notes.get(state.selected) else {
        state.set_preview(String::new());
        return;
    };
    match core.read_note(&note.path) {
        Ok(text) => state.set_preview(sanitize(&text)),
        Err(error) => {
            state.report_error(format!("Error reading {}: {error}", note.path));
            state.set_preview(String::new());
        }
    }
}

fn render(state: &State, width: u16, height: u16) -> Result<()> {
    let mut out = io::stdout();
    queue!(
        out,
        SetAttribute(Attribute::Reset),
        SetForegroundColor(Color::White),
        SetBackgroundColor(Color::DarkBlue),
        MoveTo(0, 0),
        Clear(ClearType::All)
    )?;
    if width < 50 || height < 8 {
        line(
            &mut out,
            0,
            0,
            width,
            "RKS needs a terminal at least 50 x 8",
        )?;
        line(
            &mut out,
            0,
            height.saturating_sub(1),
            width,
            "Ctrl-Q/C quit",
        )?;
        out.flush()?;
        return Ok(());
    }
    if let Some(scroll) = state.help_scroll {
        dialog_surface(&mut out, 1, height - 3, width)?;
        strip_style(&mut out)?;
        line(&mut out, 0, 0, width, "RKS — Keyboard help")?;
        dialog_style(&mut out)?;
        draw_frame(&mut out, 0, 1, width, height - 3, "Keyboard help")?;
        render_help_inset(&mut out, 1, 2, width - 2, usize::from(height - 5), scroll)?;
        command_bar(
            &mut out,
            height - 1,
            width,
            &[("F1/Esc", "Close"), ("↑↓/Pg", "Scroll"), ("Ctrl-Q", "Quit")],
        )?;
        out.flush()?;
        return Ok(());
    }
    if let Some(details) = &state.details {
        let layout = wrap_rows(&details.text, usize::from(width - 2));
        dialog_surface(&mut out, 1, height - 3, width)?;
        strip_style(&mut out)?;
        line(&mut out, 0, 0, width, "RKS — Error details")?;
        dialog_style(&mut out)?;
        draw_frame(&mut out, 0, 1, width, height - 3, "Error details")?;
        render_text(
            &mut out,
            1,
            2,
            width - 2,
            usize::from(height - 5),
            &details.text,
            &layout,
            details.scroll,
        )?;
        command_bar(
            &mut out,
            height - 1,
            width,
            &[
                ("Esc/Enter", "Close"),
                ("↑↓/Pg", "Scroll"),
                ("F1", "Help"),
                ("Ctrl-Q", "Quit"),
            ],
        )?;
        out.flush()?;
        return Ok(());
    }
    if let Some(confirm) = &state.delete_confirm {
        dialog_surface(&mut out, 1, height - 3, width)?;
        strip_style(&mut out)?;
        line(&mut out, 0, 0, width, "RKS — Archive note")?;
        let prompt = format!("Move {} to recoverable trash?", confirm.path);
        let layout = wrap_rows(&prompt, usize::from(width - 2));
        dialog_style(&mut out)?;
        draw_frame(&mut out, 0, 1, width, height - 3, "Archive note")?;
        render_text(
            &mut out,
            1,
            2,
            width - 2,
            usize::from(height - 6),
            &prompt,
            &layout,
            confirm.scroll,
        )?;
        line(
            &mut out,
            1,
            height - 4,
            width - 2,
            &format!("Type yes, then Enter: {}", confirm.input),
        )?;
        command_bar(
            &mut out,
            height - 1,
            width,
            &[
                ("F1", "Help"),
                ("Esc", "Cancel"),
                ("Enter", "Confirm"),
                ("↑↓/Pg", "Review"),
                ("Ctrl-Q", "Quit"),
            ],
        )?;
        out.flush()?;
        return Ok(());
    }
    if let Some(picker) = &state.trash {
        strip_style(&mut out)?;
        line(&mut out, 0, 0, width, "RKS — Recoverable trash")?;
        border_style(&mut out)?;
        draw_frame(
            &mut out,
            0,
            1,
            width,
            height - 3,
            "Recoverable trash — Original path / archive id / size",
        )?;
        workspace_style(&mut out)?;
        for row in 0..usize::from(height - 5) {
            let index = picker.top + row;
            if let Some(entry) = picker.rows.get(index) {
                queue!(out, MoveTo(1, row as u16 + 2))?;
                if index == picker.selected {
                    selected_style(&mut out)?;
                }
                queue!(
                    out,
                    Print(fit(
                        &sanitize(&format!(
                            "{} — {} — {} bytes",
                            entry.path, entry.id, entry.bytes
                        )),
                        usize::from(width - 2),
                    ))
                )?;
                if index == picker.selected {
                    workspace_style(&mut out)?;
                }
            }
        }
        status_line(&mut out, height - 2, width, &state.status)?;
        command_bar(
            &mut out,
            height - 1,
            width,
            &[
                ("F1", "Help"),
                ("Enter", "Restore"),
                ("Esc", "Close"),
                ("↑↓/Pg", "Move"),
                ("Ctrl-Q", "Quit"),
            ],
        )?;
        out.flush()?;
        return Ok(());
    }
    let mode = if state.content_search {
        "content"
    } else {
        "title/path"
    };
    let header = if let Some(term) = &state.find_prompt {
        format!("RKS  Find in note (literal, case-sensitive): {term}")
    } else if let Some(path) = &state.new_path {
        format!("RKS  New note path: {path}")
    } else if state.editing_search {
        format!("RKS  Search > {}  [{mode}]", state.query)
    } else {
        format!(
            " RKS  Notes  Search  View  Help  │  / {}  [{mode}]",
            state.query
        )
    };
    strip_style(&mut out)?;
    line(&mut out, 0, 0, width, &header)?;
    workspace_style(&mut out)?;
    let body_rows = usize::from(height - 5);
    if let Some(picker) = &state.links {
        let source = state
            .reader
            .as_ref()
            .map(|note| note.path.as_str())
            .unwrap_or("");
        let label = match picker.kind {
            LinkKind::Outgoing => "Outgoing links",
            LinkKind::Backlinks => "Backlinks",
        };
        border_style(&mut out)?;
        draw_frame(
            &mut out,
            0,
            1,
            width,
            height - 3,
            &format!("{label} — {source}"),
        )?;
        workspace_style(&mut out)?;
        for row in 0..body_rows {
            let index = picker.top + row;
            if let Some(link) = picker.rows.get(index) {
                queue!(out, MoveTo(1, row as u16 + 2))?;
                if index == picker.selected {
                    selected_style(&mut out)?;
                }
                let target = link
                    .resolved
                    .as_ref()
                    .map(|note| format!(" → {}", note.path))
                    .unwrap_or_default();
                queue!(
                    out,
                    Print(fit(
                        &sanitize(&format!("[{}] {}{}", link.status, link.label, target)),
                        usize::from(width - 2),
                    ))
                )?;
                if index == picker.selected {
                    workspace_style(&mut out)?;
                }
            }
        }
    } else if state.focus == Focus::Reader {
        let heading = state
            .reader
            .as_ref()
            .map(|n| format!("{}  —  {}", n.title, n.path))
            .unwrap_or_default();
        border_style(&mut out)?;
        draw_frame(&mut out, 0, 1, width, height - 3, &heading)?;
        workspace_style(&mut out)?;
        render_text_highlight(
            &mut out,
            1,
            2,
            width - 2,
            body_rows,
            &state.preview,
            &state.preview_rows,
            state.preview_scroll,
            state.find_hit.as_ref(),
        )?;
    } else {
        let left = (width / 3).max(20);
        border_style(&mut out)?;
        draw_frame(&mut out, 0, 1, left, height - 3, "Notes")?;
        draw_frame(&mut out, left, 1, width - left, height - 3, "Preview")?;
        workspace_style(&mut out)?;
        for row in 0..body_rows {
            let index = state.list_top + row;
            if let Some(note) = state.notes.get(index) {
                queue!(out, MoveTo(1, row as u16 + 2))?;
                if index == state.selected {
                    selected_style(&mut out)?;
                }
                queue!(
                    out,
                    Print(fit(
                        &sanitize(&format!("{}  {}", note.title, note.path)),
                        usize::from(left - 2),
                    ))
                )?;
                if index == state.selected {
                    workspace_style(&mut out)?;
                }
            }
        }
        render_text(
            &mut out,
            left + 1,
            2,
            width - left - 2,
            body_rows,
            &state.preview,
            &state.preview_rows,
            state.preview_scroll,
        )?;
    }
    if state.menu.is_some() {
        render_menu(&mut out, state, width, height)?;
    }
    let commands: &[(&str, &str)] = if state.menu.is_some() {
        &[
            ("←/→", "Menu"),
            ("↑/↓", "Item"),
            ("Enter", "Choose"),
            ("Esc/F10", "Close"),
            ("Ctrl-Q", "Quit"),
        ]
    } else if state.find_prompt.is_some() {
        &[
            ("F1", "Help"),
            ("Enter", "Find"),
            ("Esc", "Cancel"),
            ("Ctrl-U", "Clear"),
            ("Ctrl-Q", "Quit"),
        ]
    } else if state.new_path.is_some() {
        &[
            ("F1", "Help"),
            ("Enter", "Create"),
            ("Esc", "Cancel"),
            ("Ctrl-Q", "Quit"),
        ]
    } else if state.links.is_some() {
        &[
            ("F1", "Help"),
            ("Enter", "Open"),
            ("Esc", "Close"),
            ("↑↓/Pg", "Move"),
            ("Ctrl-Q", "Quit"),
        ]
    } else if state.editing_search {
        &[
            ("F1", "Help"),
            ("Enter", "Read"),
            ("Esc", "Finish"),
            ("Ctrl-U", "Clear"),
            ("Tab", "Mode"),
            ("Ctrl-Q", "Quit"),
        ]
    } else if state.focus == Focus::Reader {
        &[
            ("F10", "Menus"),
            ("F1", "Help"),
            ("Esc", "Browse"),
            ("l", "Links"),
            ("b", "Backlinks"),
            ("Backspace", "Previous"),
            ("Ctrl-F", "Find"),
            ("F3", "Next"),
            ("⇧F3", "Previous"),
            ("e", "Edit"),
            ("d", "Trash"),
            ("t", "Restore"),
            ("Ctrl-Q", "Quit"),
        ]
    } else {
        &[
            ("F10", "Menus"),
            ("F1", "Help"),
            ("Enter", "Read"),
            ("/", "Search"),
            ("n", "New"),
            ("e", "Edit"),
            ("d", "Trash"),
            ("t", "Restore"),
            ("F5", "Refresh"),
            ("F2", "Error"),
            ("Ctrl-Q", "Quit"),
        ]
    };
    status_line(&mut out, height - 2, width, &state.status)?;
    command_bar(&mut out, height - 1, width, commands)?;
    out.flush()?;
    Ok(())
}

fn status_line(out: &mut impl Write, y: u16, width: u16, text: &str) -> io::Result<()> {
    workspace_style(out)?;
    queue!(out, SetAttribute(Attribute::Dim))?;
    line(out, 0, y, width, text)?;
    workspace_style(out)
}

fn workspace_style(out: &mut impl Write) -> io::Result<()> {
    queue!(
        out,
        SetAttribute(Attribute::Reset),
        SetForegroundColor(Color::White),
        SetBackgroundColor(Color::DarkBlue)
    )
}

fn border_style(out: &mut impl Write) -> io::Result<()> {
    queue!(
        out,
        SetAttribute(Attribute::Bold),
        SetForegroundColor(Color::Cyan),
        SetBackgroundColor(Color::DarkBlue)
    )
}

fn selected_style(out: &mut impl Write) -> io::Result<()> {
    queue!(
        out,
        SetAttribute(Attribute::Bold),
        SetForegroundColor(Color::Black),
        SetBackgroundColor(Color::Cyan)
    )
}

fn strip_style(out: &mut impl Write) -> io::Result<()> {
    queue!(
        out,
        SetAttribute(Attribute::Bold),
        SetForegroundColor(Color::Black),
        SetBackgroundColor(Color::Grey)
    )
}

fn dialog_style(out: &mut impl Write) -> io::Result<()> {
    queue!(
        out,
        SetAttribute(Attribute::Reset),
        SetForegroundColor(Color::Black),
        SetBackgroundColor(Color::Grey)
    )
}

fn dialog_surface(out: &mut impl Write, y: u16, height: u16, width: u16) -> io::Result<()> {
    dialog_style(out)?;
    for row in y..y.saturating_add(height) {
        queue!(out, MoveTo(0, row), Print(" ".repeat(usize::from(width))))?;
    }
    Ok(())
}

fn draw_frame(
    out: &mut impl Write,
    x: u16,
    y: u16,
    width: u16,
    height: u16,
    title: &str,
) -> io::Result<()> {
    let inner = usize::from(width.saturating_sub(2));
    queue!(
        out,
        MoveTo(x, y),
        Print("┌"),
        Print("─".repeat(inner)),
        Print("┐")
    )?;
    for row in y + 1..y + height - 1 {
        queue!(
            out,
            MoveTo(x, row),
            Print("│"),
            MoveTo(x + width - 1, row),
            Print("│")
        )?;
    }
    queue!(
        out,
        MoveTo(x, y + height - 1),
        Print("└"),
        Print("─".repeat(inner)),
        Print("┘")
    )?;
    if width > 4 {
        queue!(
            out,
            MoveTo(x + 2, y),
            Print(clip(
                &sanitize(&format!(" {title} ")),
                usize::from(width - 4)
            ))
        )?;
    }
    Ok(())
}

fn menu_shortcut(action: MenuAction) -> &'static str {
    match action {
        MenuAction::New => "n",
        MenuAction::Edit => "e",
        MenuAction::Trash => "d",
        MenuAction::Recover => "t",
        MenuAction::Quit => "Ctrl-Q",
        MenuAction::SearchVault => "/",
        MenuAction::FindNote => "Ctrl-F",
        MenuAction::FindNext => "F3",
        MenuAction::FindPrevious => "Shift-F3",
        MenuAction::Refresh => "F5",
        MenuAction::Read => "Enter",
        MenuAction::BackToList => "Esc",
        MenuAction::Links => "l",
        MenuAction::Backlinks => "b",
        MenuAction::PreviousNote => "Backspace",
        MenuAction::KeyboardHelp => "F1",
        MenuAction::LastError => "F2",
    }
}

fn render_menu(
    out: &mut impl Write,
    state: &State,
    screen_width: u16,
    screen_height: u16,
) -> io::Result<()> {
    let Some(menu) = &state.menu else {
        return Ok(());
    };
    let items = menu_items(menu.menu);
    let label_width = items
        .iter()
        .map(|(label, _)| display_width(label))
        .max()
        .unwrap_or(1);
    let shortcut_width = items
        .iter()
        .map(|(_, action)| display_width(menu_shortcut(*action)))
        .max()
        .unwrap_or(1);
    let width = label_width
        .saturating_add(shortcut_width)
        .saturating_add(4)
        .min(usize::from(screen_width)) as u16;
    let x = MENU_X[menu.menu].min(screen_width.saturating_sub(width));
    strip_style(out)?;
    queue!(
        out,
        MoveTo(MENU_X[menu.menu], 0),
        SetForegroundColor(Color::Black),
        SetBackgroundColor(Color::Cyan),
        SetAttribute(Attribute::Bold),
        Print(MENU_NAMES[menu.menu])
    )?;
    let height = (items.len() as u16 + 2).min(screen_height - 3);
    dialog_style(out)?;
    for row in 1..1 + height {
        queue!(out, MoveTo(x, row), Print(" ".repeat(usize::from(width))))?;
    }
    draw_frame(out, x, 1, width, height, MENU_NAMES[menu.menu])?;
    dialog_style(out)?;
    let visible = usize::from(height - 2);
    if menu.top > 0 {
        queue!(out, MoveTo(x + width - 4, 1), Print(" ↑ "))?;
    }
    if menu.top + visible < items.len() {
        queue!(out, MoveTo(x + width - 4, height), Print(" ↓ "))?;
    }
    for (row, (label, action)) in items.iter().skip(menu.top).take(visible).enumerate() {
        let index = menu.top + row;
        let enabled = menu_enabled(state, *action);
        if index == menu.item && enabled {
            selected_style(out)?;
        } else if index == menu.item {
            queue!(
                out,
                SetAttribute(Attribute::Bold),
                SetForegroundColor(Color::DarkGrey),
                SetBackgroundColor(Color::Cyan)
            )?;
        } else if !enabled {
            queue!(
                out,
                SetAttribute(Attribute::Reset),
                SetForegroundColor(Color::DarkGrey),
                SetBackgroundColor(Color::Grey)
            )?;
        }
        let shortcut = menu_shortcut(*action);
        queue!(
            out,
            MoveTo(x + 1, row as u16 + 2),
            Print(fit(
                label,
                usize::from(width - 2).saturating_sub(display_width(shortcut))
            )),
            SetAttribute(Attribute::Bold),
            Print(shortcut)
        )?;
        dialog_style(out)?;
    }
    workspace_style(out)?;
    Ok(())
}

// Gray DOS-style command strip with dark-blue hotkeys.
fn command_bar(
    out: &mut impl Write,
    y: u16,
    width: u16,
    commands: &[(&str, &str)],
) -> io::Result<()> {
    queue!(
        out,
        SetAttribute(Attribute::Reset),
        SetForegroundColor(Color::Black),
        SetBackgroundColor(Color::Grey),
        MoveTo(0, y),
        Print(" ".repeat(usize::from(width))),
        MoveTo(0, y)
    )?;
    let mut used = 0;
    for (index, (key, label)) in commands.iter().enumerate() {
        let gap = if index == 0 { " " } else { "  │  " };
        let cells = format!("{gap}{key} {label}")
            .chars()
            .map(|c| UnicodeWidthChar::width(c).unwrap_or(0))
            .sum::<usize>();
        let reserve = if index + 1 < commands.len() { 2 } else { 0 };
        if used + cells + reserve > usize::from(width) {
            if used + 2 <= usize::from(width) {
                queue!(out, Print(" …"))?;
            }
            break;
        }
        queue!(
            out,
            Print(gap),
            SetAttribute(Attribute::Bold),
            SetForegroundColor(Color::DarkBlue),
            Print(*key),
            SetAttribute(Attribute::NormalIntensity),
            SetForegroundColor(Color::Black),
            Print(" "),
            Print(*label)
        )?;
        used += cells;
    }
    workspace_style(out)
}

fn render_help_inset(
    out: &mut impl Write,
    x: u16,
    y: u16,
    width: u16,
    rows: usize,
    scroll: usize,
) -> io::Result<()> {
    let mut bold = Vec::new();
    let mut offset = 0;
    let mut section_start = true;
    for chunk in HELP.split_inclusive('\n') {
        let text = chunk.trim_end_matches('\n');
        if !text.is_empty() {
            if section_start {
                bold.push(offset..offset + text.len());
            } else if let Some(end) = text.find("  ") {
                bold.push(offset..offset + end);
            }
        }
        section_start = text.is_empty();
        offset += chunk.len();
    }
    for (row, span) in wrap_rows(HELP, usize::from(width))
        .iter()
        .skip(scroll)
        .take(rows)
        .enumerate()
    {
        queue!(out, MoveTo(x, row as u16 + y))?;
        let mut active = false;
        let mut used = 0;
        for (index, c) in HELP[span.clone()].char_indices() {
            let emphasized = bold
                .iter()
                .any(|range| range.contains(&(span.start + index)));
            if emphasized != active {
                queue!(
                    out,
                    SetAttribute(if emphasized {
                        Attribute::Bold
                    } else {
                        Attribute::NormalIntensity
                    })
                )?;
                active = emphasized;
            }
            queue!(out, Print(c))?;
            used += UnicodeWidthChar::width(c).unwrap_or(0);
        }
        queue!(
            out,
            SetAttribute(Attribute::NormalIntensity),
            Print(" ".repeat(usize::from(width).saturating_sub(used)))
        )?;
    }
    Ok(())
}

// Store byte ranges instead of copying the note into a second set of strings.
// Preserve every character and explicit blank line; prefer whitespace breaks.
fn wrap_rows(text: &str, width: usize) -> Vec<Range<usize>> {
    let width = width.max(2);
    let mut rows = Vec::new();
    let mut base = 0;
    for chunk in text.split_inclusive('\n') {
        let line = chunk.strip_suffix('\n').unwrap_or(chunk);
        if line.is_empty() {
            rows.push(base..base);
        }
        let mut start = 0;
        while start < line.len() {
            let mut end = start;
            let mut used = 0;
            let mut whitespace = None;
            for (index, c) in line[start..].char_indices() {
                let cells = UnicodeWidthChar::width(c).unwrap_or(0);
                if used + cells > width && end > start {
                    break;
                }
                used += cells;
                end = start + index + c.len_utf8();
                if c.is_whitespace() {
                    whitespace = Some(end);
                }
            }
            if end < line.len() {
                end = whitespace.unwrap_or(end);
            }
            rows.push(base + start..base + end);
            start = end;
        }
        base += chunk.len();
    }
    rows
}

fn render_text(
    out: &mut impl Write,
    x: u16,
    y: u16,
    width: u16,
    rows: usize,
    text: &str,
    layout: &[Range<usize>],
    scroll: usize,
) -> io::Result<()> {
    for (row, span) in layout.iter().skip(scroll).take(rows).enumerate() {
        line(out, x, y + row as u16, width, &text[span.clone()])?;
    }
    Ok(())
}

fn render_text_highlight(
    out: &mut impl Write,
    x: u16,
    y: u16,
    width: u16,
    rows: usize,
    text: &str,
    layout: &[Range<usize>],
    scroll: usize,
    hit: Option<&Range<usize>>,
) -> io::Result<()> {
    for (row, span) in layout.iter().skip(scroll).take(rows).enumerate() {
        let Some(mark) = hit.and_then(|hit| range_overlap(span, hit)) else {
            line(out, x, y + row as u16, width, &text[span.clone()])?;
            continue;
        };
        let before = sanitize(&text[span.start..mark.start]);
        let matched = sanitize(&text[mark.clone()]);
        let after = sanitize(&text[mark.end..span.end]);
        let used = display_width(&before) + display_width(&matched) + display_width(&after);
        queue!(
            out,
            MoveTo(x, y + row as u16),
            Print(before),
            SetAttribute(Attribute::Reverse),
            Print(matched),
            SetAttribute(Attribute::Reset),
            Print(after),
            Print(" ".repeat(usize::from(width).saturating_sub(used)))
        )?;
    }
    Ok(())
}

fn range_overlap(row: &Range<usize>, hit: &Range<usize>) -> Option<Range<usize>> {
    let start = row.start.max(hit.start);
    let end = row.end.min(hit.end);
    (start < end).then_some(start..end)
}

fn display_width(text: &str) -> usize {
    text.chars()
        .map(|c| UnicodeWidthChar::width(c).unwrap_or(0))
        .sum()
}

fn line(out: &mut impl Write, x: u16, y: u16, width: u16, text: &str) -> io::Result<()> {
    queue!(
        out,
        MoveTo(x, y),
        Print(fit(&sanitize(text), width as usize))
    )
}

fn sanitize(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            '\n' => c,
            '\t' => ' ',
            c if c.is_control() => '�',
            c => c,
        })
        .collect()
}

fn fit(text: &str, width: usize) -> String {
    let mut result = clip(text, width);
    let used = display_width(&result);
    result.extend(std::iter::repeat(' ').take(width.saturating_sub(used)));
    result
}

fn clip(text: &str, width: usize) -> String {
    let mut result = String::new();
    let mut used = 0;
    for c in text.chars() {
        let char_width = UnicodeWidthChar::width(c).unwrap_or(0);
        if used + char_width > width {
            break;
        }
        result.push(c);
        used += char_width;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn error_details_preserve_recovery_text_and_note_context() {
        let mut state = State::new();
        state.query = "project".into();
        state.preview_scroll = 7;
        state.report_error("editor failed; copy at /long/path/note.md\u{1b}[2J".into());
        let message = state.details.as_ref().unwrap().text.clone();
        assert!(message.contains("/long/path/note.md"));
        assert!(!message.contains('\u{1b}'));
        state.details = None;
        state.status = "Index refreshed".into();
        state.open_error();
        assert_eq!(state.details.as_ref().unwrap().text, message);
        assert_eq!((&*state.query, state.preview_scroll), ("project", 7));
    }

    #[test]
    fn wraps_words_and_long_tokens_without_losing_unicode_or_blank_lines() {
        let text = "one two three\n\n界界e\u{301}abcdefghij";
        let rows = wrap_rows(text, 5);
        let visible: Vec<&str> = rows.iter().map(|span| &text[span.clone()]).collect();
        assert_eq!(&visible[..4], &["one ", "two ", "three", ""]);
        assert_eq!(visible.concat(), text.replace('\n', ""));
        assert!(visible.iter().all(|line| line
            .chars()
            .map(|c| UnicodeWidthChar::width(c).unwrap_or(0))
            .sum::<usize>()
            <= 5));
        assert!(visible.contains(&"界界e\u{301}"));
        assert!(wrap_rows("", 10).is_empty());
        assert_eq!(wrap_rows("\n\n", 10), vec![0..0, 1..1]);
    }

    #[test]
    fn wrapped_scroll_reaches_end_and_resize_keeps_text_anchor() {
        let mut state = State::new();
        state.set_preview("0123456789".repeat(20));
        state.layout_preview(10);
        state.scroll_preview(100, 3);
        assert_eq!(state.preview_scroll, 17);
        let offset = state.reading_offset();
        state.layout_preview(7);
        assert!(state.preview_rows[state.preview_scroll].contains(&offset));
        state.scroll_preview(100, 3);
        assert_eq!(state.preview_rows.last().unwrap().end, state.preview.len());
        state.preview_anchor = Some(offset);
        state.layout_preview(10);
        assert_eq!(state.reading_offset(), offset);
    }

    fn notes(count: usize) -> Vec<Note> {
        (0..count)
            .map(|i| Note {
                path: format!("{i}.md"),
                title: format!("Note {i}"),
            })
            .collect()
    }

    #[test]
    fn navigation_clamps_and_keeps_selection_visible() {
        let mut state = State::new();
        state.replace_notes(notes(10));
        state.move_selection(7, 3);
        assert_eq!((state.selected, state.list_top), (7, 5));
        state.move_selection(99, 3);
        assert_eq!((state.selected, state.list_top), (9, 7));
        state.move_selection(-99, 3);
        assert_eq!((state.selected, state.list_top), (0, 0));
    }

    #[test]
    fn parses_both_list_and_search_shapes() {
        let list = parse_notes(json!([{"path":"a.md","title":"A"}])).unwrap();
        let search = parse_notes(json!({"results":[{"path":"b.md","title":"B"}]})).unwrap();
        assert_eq!(list[0].path, "a.md");
        assert_eq!(search[0].path, "b.md");
    }

    #[test]
    fn preview_scroll_is_bounded() {
        let mut state = State::new();
        state.set_preview("1\n2\n3\n4\n5".into());
        state.layout_preview(80);
        state.scroll_preview(99, 2);
        assert_eq!(state.preview_scroll, 3);
        state.scroll_preview(-99, 2);
        assert_eq!(state.preview_scroll, 0);
    }

    #[test]
    fn selects_a_saved_path_after_results_refresh() {
        let mut state = State::new();
        state.replace_notes(notes(5));
        assert!(state.select_path("3.md"));
        state.clamp_view(2);
        assert_eq!((state.selected, state.list_top), (3, 2));
        assert!(!state.select_path("missing.md"));
        assert_eq!(state.selected, 3);
    }

    #[test]
    fn link_resolution_only_opens_resolved_internal_paths() {
        let links = parse_links(
            json!([
                {"target":"Target","alias":null,"status":"resolved","resolved_path":"deep/target.md"},
                {"target":"Missing","alias":null,"status":"missing","resolved_path":null},
                {"target":"https://example.com","alias":null,"status":"external","resolved_path":null}
            ]),
            LinkKind::Outgoing,
        )
        .unwrap();
        assert_eq!(links[0].resolved.as_ref().unwrap().path, "deep/target.md");
        assert!(links[1].resolved.is_none());
        assert!(links[2].resolved.is_none());
    }

    #[test]
    fn reader_history_is_bounded_and_keeps_text_offset() {
        let mut state = State::new();
        for i in 0..=HISTORY_LIMIT {
            state.push_history(
                Note {
                    path: format!("{i}.md"),
                    title: i.to_string(),
                },
                i,
            );
        }
        assert_eq!(state.history.len(), HISTORY_LIMIT);
        assert_eq!(state.history[0].note.path, "1.md");
        assert_eq!(state.history.last().unwrap().offset, HISTORY_LIMIT);
    }

    #[test]
    fn trash_rows_keep_path_id_and_size() {
        let rows = parse_trash(json!([
            {"trash_id":"entry-abc","path":"folder/note.md","bytes":42}
        ]))
        .unwrap();
        assert_eq!(
            rows[0],
            TrashEntry {
                id: "entry-abc".into(),
                path: "folder/note.md".into(),
                bytes: 42,
            }
        );
    }

    #[test]
    fn menus_scroll_at_minimum_height_and_disable_contextual_actions() {
        let mut state = State::new();
        state.menu = Some(MenuState {
            menu: 0,
            item: 0,
            top: 0,
        });
        move_menu_item(&mut state, 4, 3);
        let menu = state.menu.as_ref().unwrap();
        assert_eq!((menu.item, menu.top), (4, 2));
        assert!(!menu_enabled(&state, MenuAction::Edit));
        assert!(!menu_enabled(&state, MenuAction::Read));
        assert!(menu_enabled(&state, MenuAction::SearchVault));
        state.focus = Focus::Reader;
        state.reader = Some(Note {
            path: "reader.md".into(),
            title: "Reader".into(),
        });
        assert!(menu_enabled(&state, MenuAction::Edit));
        assert!(menu_enabled(&state, MenuAction::BackToList));
        assert!(!menu_enabled(&state, MenuAction::SearchVault));
    }

    #[test]
    fn reader_find_moves_both_directions_and_wraps_on_unicode_boundaries() {
        let text = "é Caféneedle middle Caféneedle";
        let term = "Caféneedle";
        let first = find_forward(text, term, 1).unwrap();
        assert_eq!(&text[first.0.clone()], term);
        assert!(!first.1);
        let second = find_forward(text, term, first.0.end).unwrap();
        assert!(second.0.start > first.0.start);
        assert_eq!(find_forward(text, term, text.len()).unwrap().0, first.0);
        assert_eq!(
            find_backward(text, term, second.0.start).unwrap().0,
            first.0
        );
        let wrapped_back = find_backward(text, term, first.0.start).unwrap();
        assert_eq!(wrapped_back.0, second.0);
        assert!(wrapped_back.1);

        let only = "needle";
        assert!(find_forward(only, only, only.len()).unwrap().1);
        assert!(find_backward(only, only, 0).unwrap().1);
    }

    #[test]
    fn highlight_intersects_each_wrapped_row_at_byte_boundaries() {
        let hit = 2..8;
        assert_eq!(range_overlap(&(0..5), &hit), Some(2..5));
        assert_eq!(range_overlap(&(5..10), &hit), Some(5..8));
        assert_eq!(range_overlap(&(8..12), &hit), None);
    }

    #[test]
    fn clipping_respects_wide_characters_and_sanitizes_controls() {
        assert_eq!(fit("a界b", 3), "a界");
        assert_eq!(sanitize("ok\u{1b}\t\r"), "ok� �");
    }
}
