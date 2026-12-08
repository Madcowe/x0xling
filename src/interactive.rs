//! Interactive human TUI.
//!
//! One raw-mode crossterm screen, shared async producers (x0xling SSE, local
//! IPC SSE, heartbeat, 100ms tick), one render loop. Domain state lives in
//! [`AppCore`]; this module owns only terminal widgets and drawing.

use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use crossterm::cursor::{Hide, MoveTo, Show};
use crossterm::event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::style::{Color, Print, ResetColor, SetForegroundColor};
use crossterm::terminal::{
    Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use crossterm::{execute, queue};
use futures_util::StreamExt;
use tokio::sync::Mutex;
use tokio::time::interval;

pub use crate::app::InteractiveConfig;
use crate::app::{AppCommand, AppCore};
use crate::state::xophi::XophiState;

#[derive(Clone, Copy)]
struct CommandEntry {
    name: &'static str,
    args: &'static str,
    description: &'static str,
}

struct CommandPicker {
    selected: usize,
    filtered: Vec<CommandEntry>,
}

struct StyledLine {
    text: String,
    color: Option<Color>,
}

impl StyledLine {
    fn new(text: impl Into<String>, color: Option<Color>) -> Self {
        Self {
            text: text.into(),
            color,
        }
    }
}

const COMMANDS: &[CommandEntry] = &[
    CommandEntry {
        name: "/feed",
        args: "<snack>",
        description: "Feed x0phi a snack",
    },
    CommandEntry {
        name: "/lure",
        args: "<bait>",
        description: "Cast a lure",
    },
    CommandEntry {
        name: "/trail",
        args: "[addr]",
        description: "View a jobbie trail",
    },
    CommandEntry {
        name: "/status",
        args: "",
        description: "Show x0phi's status",
    },
    CommandEntry {
        name: "/quit",
        args: "",
        description: "Exit x0xling",
    },
];

struct App {
    core: Arc<Mutex<AppCore>>,
    input: String,
    anim_frame: u32,
    cmd_picker: Option<CommandPicker>,
    dirty: bool,
}

impl App {
    fn open_command_picker(&mut self) {
        self.cmd_picker = Some(CommandPicker {
            selected: 0,
            filtered: COMMANDS.to_vec(),
        });
    }

    fn refilter_command_picker(&mut self) {
        if self.input.is_empty() || !self.input.starts_with('/') {
            self.cmd_picker = None;
            return;
        }
        let filtered: Vec<CommandEntry> = COMMANDS
            .iter()
            .copied()
            .filter(|entry| entry.name.starts_with(self.input.as_str()))
            .collect();
        if filtered.is_empty() {
            self.cmd_picker = None;
            return;
        }
        if let Some(picker) = &mut self.cmd_picker {
            picker.selected = picker.selected.min(filtered.len() - 1);
            picker.filtered = filtered;
        }
    }

    /// Parse the TUI's line-oriented input, then execute the shared command.
    async fn submit_input(&mut self) {
        let input = self.input.trim().to_string();
        self.input.clear();
        if input.is_empty() {
            return;
        }
        let command = if let Some(rest) = input.strip_prefix("/feed") {
            AppCommand::Feed {
                snack: rest.trim().to_string(),
            }
        } else if let Some(rest) = input.strip_prefix("/lure") {
            AppCommand::Lure {
                bait: rest.trim().to_string(),
            }
        } else if let Some(rest) = input.strip_prefix("/trail") {
            let address = rest.trim();
            AppCommand::Trail {
                address: (!address.is_empty()).then(|| address.to_string()),
            }
        } else if input == "/status" {
            AppCommand::Status
        } else if input == "/quit" || input == "/exit" {
            AppCommand::Quit
        } else if input.starts_with('/') {
            let mut core = self.core.lock().await;
            core.say("! commands: /feed <snack>, /lure <bait>, /trail [addr], /status, /quit");
            return;
        } else {
            AppCommand::Chat {
                text: input.clone(),
            }
        };

        let mut core = self.core.lock().await;
        if let Err(e) = core.execute(command).await {
            core.say(format!("! {e}"));
        }
        core.notify_change();
        self.dirty = true;
    }
}

/// Run interactive mode until `/quit` or Ctrl+C.
pub async fn run(config: InteractiveConfig) -> Result<(), String> {
    let core = Arc::new(Mutex::new(AppCore::boot(config).await));
    let app = Arc::new(Mutex::new(App {
        core: core.clone(),
        input: String::new(),
        anim_frame: 0,
        cmd_picker: None,
        dirty: true,
    }));
    AppCore::spawn_producers(core.clone()).await;
    run_terminal(app, core).await
}

async fn run_terminal(app: Arc<Mutex<App>>, core: Arc<Mutex<AppCore>>) -> Result<(), String> {
    enable_raw_mode().map_err(|e| e.to_string())?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, Hide).map_err(|e| e.to_string())?;

    let result = terminal_loop(app, core.clone(), &mut stdout).await;

    let mut core_guard = core.lock().await;
    core_guard.save_state();
    if core_guard.hosting {
        let vars = core_guard.vars();
        let goodbye = core_guard.xophi.personality.generate(
            "farewells",
            &vars.iter().map(|(k, v)| (*k, v.as_str())).collect(),
        );
        if !goodbye.is_empty() {
            core_guard.say(format!("x0phi: {goodbye}"));
        }
        let departure = core_guard
            .xophi
            .departure(&core_guard.own_agent_id, None, "host_offline");
        core_guard.publish(&departure);
    }
    core_guard.quit = true;
    drop(core_guard);

    execute!(stdout, Show, LeaveAlternateScreen).map_err(|e| e.to_string())?;
    disable_raw_mode().map_err(|e| e.to_string())?;
    println!("*x0phi waves goodbye* terminal restored.");
    result
}

async fn terminal_loop(
    app: Arc<Mutex<App>>,
    core: Arc<Mutex<AppCore>>,
    stdout: &mut io::Stdout,
) -> Result<(), String> {
    let mut events = EventStream::new();
    let mut render_tick = interval(Duration::from_millis(50));
    loop {
        {
            let mut app = app.lock().await;
            if core.lock().await.quit {
                return Ok(());
            }
            if app.dirty {
                let mut core = core.lock().await;
                render(&mut app, &mut core, stdout).map_err(|e| e.to_string())?;
                app.dirty = false;
            }
        }
        tokio::select! {
            _ = render_tick.tick() => {
                app.lock().await.dirty = true;
            }
            maybe_event = events.next() => {
                let Some(Ok(event)) = maybe_event else { continue };
                let mut app = app.lock().await;
                match event {
                    Event::Key(KeyEvent { kind, .. }) if kind != KeyEventKind::Press => {}
                    Event::Key(KeyEvent { code: KeyCode::Char('c'), modifiers, .. })
                        if modifiers.contains(KeyModifiers::CONTROL) =>
                    {
                        core.lock().await.quit = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Up, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        if let Some(picker) = &mut app.cmd_picker {
                            picker.selected = picker.selected.saturating_sub(1);
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Down, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        if let Some(picker) = &mut app.cmd_picker {
                            picker.selected =
                                (picker.selected + 1).min(picker.filtered.len().saturating_sub(1));
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Tab, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        let entry = app
                            .cmd_picker
                            .as_ref()
                            .and_then(|picker| picker.filtered.get(picker.selected))
                            .copied();
                        if let Some(entry) = entry {
                            app.input = if entry.args.is_empty() {
                                entry.name.to_string()
                            } else {
                                format!("{} ", entry.name)
                            };
                        }
                        app.cmd_picker = None;
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Enter, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        let entry = app
                            .cmd_picker
                            .as_ref()
                            .and_then(|picker| picker.filtered.get(picker.selected))
                            .copied();
                        app.cmd_picker = None;
                        if let Some(entry) = entry {
                            app.input = if entry.args.is_empty() {
                                entry.name.to_string()
                            } else {
                                format!("{} ", entry.name)
                            };
                            if entry.args.is_empty() {
                                app.submit_input().await;
                            }
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Char(c), .. }) => {
                        let was_empty = app.input.is_empty();
                        app.input.push(c);
                        if app.cmd_picker.is_some() {
                            app.refilter_command_picker();
                        } else if c == '/' && was_empty {
                            app.open_command_picker();
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Backspace, .. }) => {
                        app.input.pop();
                        if app.cmd_picker.is_some() {
                            app.refilter_command_picker();
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Enter, .. }) => {
                        app.submit_input().await;
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Esc, .. }) => {
                        app.cmd_picker = None;
                        app.input.clear();
                        app.dirty = true;
                    }
                    Event::Resize(_, _) => app.dirty = true,
                    _ => {}
                }
            }
        }
    }
}

fn render(app: &mut App, core: &mut AppCore, stdout: &mut io::Stdout) -> io::Result<()> {
    let (width, height) = crossterm::terminal::size().unwrap_or((80, 24));
    let width = width.max(40) as usize;
    let inner = width.saturating_sub(4);
    queue!(stdout, MoveTo(0, 0), Clear(ClearType::All))?;

    app.anim_frame = app.anim_frame.wrapping_add(1);
    let art = ascii_art(
        &core.xophi.state,
        core.xophi.attention_pct(),
        app.anim_frame,
    );
    let mut lines: Vec<StyledLine> = Vec::new();
    lines.push(StyledLine::new(border_top(inner), Some(Color::DarkCyan)));
    for art_line in &art {
        lines.push(StyledLine::new(
            format!(
                "║  {:<width$}  ║",
                art_line,
                width = inner.saturating_sub(4)
            ),
            Some(Color::Magenta),
        ));
    }
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}  ║",
            "x0phi the zocksling",
            width = inner.saturating_sub(4)
        ),
        Some(Color::Cyan),
    ));
    lines.push(StyledLine::new(
        format!("╠{}╣", "═".repeat(inner)),
        Some(Color::DarkCyan),
    ));

    let status = match &core.xophi.state {
        XophiState::Visiting { .. } => "Visiting YOU!",
        XophiState::Digesting { .. } => "Digesting...",
        XophiState::Sleeping => "Asleep (no peers)",
        XophiState::Hopping { .. } => "Hopping!",
        XophiState::Unhatched => "Observing",
        XophiState::Hatching { .. } => "Hatching...",
    };
    let bar_color = match core.xophi.attention_pct() {
        0..=25 => Color::Red,
        26..=55 => Color::Yellow,
        _ => Color::Green,
    };
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}║",
            format!(
                "Attention: {}",
                attention_bar(core.xophi.attention_pct(), 20)
            ),
            width = inner.saturating_sub(2)
        ),
        Some(bar_color),
    ));
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}║",
            format!(
                "Jobbies: {:<4}│  Status: {}",
                core.xophi.jobbie_count, status
            ),
            width = inner.saturating_sub(2)
        ),
        Some(Color::DarkYellow),
    ));
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}║",
            format!(
                "Latest: {}",
                core.xophi
                    .latest_jobbie_addr
                    .as_deref()
                    .map(|a| crate::jobbie::truncate(a, 16))
                    .unwrap_or_else(|| "(none)".into())
            ),
            width = inner.saturating_sub(2)
        ),
        Some(Color::DarkYellow),
    ));
    lines.push(StyledLine::new(
        format!("╠{}╣", "═".repeat(inner)),
        Some(Color::DarkCyan),
    ));

    let picker_height = app
        .cmd_picker
        .as_ref()
        .map_or(0, |picker| picker.filtered.len().min(5) + 2);
    let picker_bottom = (height as usize).saturating_sub(3);
    let log_bottom = picker_bottom.saturating_sub(picker_height);
    let log_capacity = log_bottom.saturating_sub(lines.len());
    let mut log_lines: Vec<StyledLine> = Vec::new();
    for line in &core.log {
        let color = log_color(line);
        for wrapped in wrap(line, inner.saturating_sub(4)) {
            log_lines.push(StyledLine::new(
                format!("║  {:<width$}  ║", wrapped, width = inner.saturating_sub(4)),
                color,
            ));
        }
    }
    if log_lines.len() > log_capacity {
        log_lines.drain(..log_lines.len() - log_capacity);
    }
    lines.extend(log_lines);
    while lines.len() < log_bottom {
        lines.push(StyledLine::new(
            format!("║  {:<width$}  ║", "", width = inner.saturating_sub(4)),
            None,
        ));
    }
    if let Some(picker) = &app.cmd_picker {
        lines.extend(picker_lines(picker, inner));
    }
    lines.push(StyledLine::new(
        format!("╠{}╣", "═".repeat(inner)),
        Some(Color::DarkCyan),
    ));
    let input = if app.cmd_picker.is_some() {
        app.input.clone()
    } else {
        format!("{} (type / for commands)", app.input)
    };
    lines.push(StyledLine::new(
        format!("║  > {:<width$}║", input, width = inner.saturating_sub(4)),
        Some(Color::White),
    ));
    lines.push(StyledLine::new(
        format!("╚{}╝", "═".repeat(inner)),
        Some(Color::White),
    ));

    for line in lines.iter().take(height as usize) {
        if let Some(color) = line.color {
            queue!(
                stdout,
                SetForegroundColor(color),
                Print(&line.text),
                ResetColor,
                Print("\r\n")
            )?;
        } else {
            queue!(stdout, Print(&line.text), Print("\r\n"))?;
        }
    }
    stdout.flush()
}

fn picker_lines(picker: &CommandPicker, inner: usize) -> Vec<StyledLine> {
    let content_width = inner.saturating_sub(8);
    let mut lines = Vec::new();
    lines.push(StyledLine::new(
        format!("║  ┌{}┐  ║", "─".repeat(content_width.saturating_add(2))),
        Some(Color::DarkGrey),
    ));
    for (idx, entry) in picker.filtered.iter().take(5).enumerate() {
        let marker = if idx == picker.selected { "▸ " } else { "  " };
        let command = if entry.args.is_empty() {
            entry.name.to_string()
        } else {
            format!("{} {}", entry.name, entry.args)
        };
        let text: String = format!("{marker}{command}  {}", entry.description)
            .chars()
            .take(content_width)
            .collect();
        let color = if idx == picker.selected {
            Color::Cyan
        } else {
            Color::DarkGrey
        };
        lines.push(StyledLine::new(
            format!("║  │ {:<width$} │  ║", text, width = content_width),
            Some(color),
        ));
    }
    lines.push(StyledLine::new(
        format!("║  └{}┘  ║", "─".repeat(content_width.saturating_add(2))),
        Some(Color::DarkGrey),
    ));
    lines
}

fn log_color(line: &str) -> Option<Color> {
    if line.starts_with("x0phi:") {
        Some(Color::Magenta)
    } else if line.starts_with("you:") {
        Some(Color::Green)
    } else if line.starts_with('~') {
        Some(Color::Cyan)
    } else if line.starts_with('!') {
        Some(Color::Red)
    } else {
        None
    }
}

fn border_top(inner: usize) -> String {
    format!("╔{}╗", "═".repeat(inner))
}

fn attention_bar(pct: u8, width: usize) -> String {
    let filled = (pct as usize * width) / 100;
    format!(
        "[{}{}] {}%",
        "█".repeat(filled),
        "░".repeat(width.saturating_sub(filled)),
        pct
    )
}

fn wrap(text: &str, width: usize) -> Vec<String> {
    if width == 0 {
        return vec![text.to_string()];
    }
    let mut out = Vec::new();
    let mut current = String::new();
    for word in text.split_whitespace() {
        if current.is_empty() {
            current.push_str(word);
        } else if current.chars().count() + 1 + word.chars().count() <= width {
            current.push(' ');
            current.push_str(word);
        } else {
            out.push(std::mem::take(&mut current));
            current.push_str(word);
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    if out.is_empty() {
        out.push(String::new());
    }
    out
}

fn ascii_art(state: &XophiState, attention_pct: u8, frame: u32) -> Vec<String> {
    let (pad, face, body) = match state {
        XophiState::Visiting { .. } if attention_pct > 50 => (0, "( x 0 x )", "/| _ _ |\\"),
        XophiState::Visiting { .. } if attention_pct > 25 => match frame / 20 % 2 {
            0 => (0, "( x 0 x )", "/| _ _ |\\"),
            _ => (0, "( x _ x )", "/| _ _ |\\"),
        },
        XophiState::Visiting { .. } => match frame / 30 % 2 {
            0 => (0, "( - _ - )", "/| _ _ |\\"),
            _ => (0, "( -   - )", "/| _ _ |\\"),
        },
        XophiState::Digesting { .. } => match frame / 6 % 4 {
            0 => (0, "( x _ x )", "/| ~~~ |\\"),
            1 => (0, "( x o x )", "/| === |\\"),
            2 => (0, "( x _ x )", "/| *** |\\"),
            _ => (0, "( x ~ x )", "/| === |\\"),
        },
        XophiState::Sleeping => match frame / 40 % 3 {
            0 => (0, "( - _ - ) z", "/| _ _ |\\"),
            1 => (0, "( - _ - ) zZ", "/| _ _ |\\"),
            _ => (0, "( - _ - ) zZz", "/| _ _ |\\"),
        },
        XophiState::Hopping { .. } => match frame / 4 % 4 {
            0 => (0, "( > 0 < )", "/| _ _ |\\"),
            1 => (2, "( > 0 < )", "/| _ _ |\\"),
            2 => (4, "( > 0 < )", "/| _ _ |\\"),
            _ => (2, "( > 0 < )", "/| _ _ |\\"),
        },
        XophiState::Unhatched | XophiState::Hatching { .. } => match frame / 20 % 2 {
            0 => (0, "( ? _ ? )", "/| _ _ |\\"),
            _ => (0, "( ? . ? )", "/| _ _ |\\"),
        },
    };
    let feet = match state {
        XophiState::Visiting { .. } if attention_pct > 50 && frame / 10 % 2 == 1 => "\\|   |/",
        _ => " |/   \\|",
    };
    let pad = " ".repeat(pad);
    vec![
        format!("{pad}{face}"),
        format!("{pad}{body}"),
        format!("{pad}{feet}"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attention_bar_scales() {
        assert_eq!(attention_bar(0, 10), "[░░░░░░░░░░] 0%");
        assert_eq!(attention_bar(100, 10), "[██████████] 100%");
        assert!(attention_bar(50, 10).starts_with("[█████"));
    }

    #[test]
    fn wrap_respects_width() {
        let lines = wrap("hello world this is fine", 11);
        assert!(lines.iter().all(|l| l.chars().count() <= 11));
        assert_eq!(lines[0], "hello world");
    }

    #[test]
    fn art_changes_with_state() {
        let normal = ascii_art(
            &XophiState::Visiting {
                host_agent: "h".into(),
                attention: crate::state::attention::AttentionMeter::new(),
                arrived_at: std::time::Instant::now(),
            },
            80,
            0,
        );
        assert_eq!(normal[0], "( x 0 x )");
        let sleepy = ascii_art(&XophiState::Sleeping, 0, 0);
        assert_eq!(sleepy[0], "( - _ - ) z");
    }
}
