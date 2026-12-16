use rune::{
    AppHandle, Tray, TrayError, TrayEvent, TrayIcon, TrayItem, TraySpec,
};

use crate::{Controller, StatusBadge, WINDOW_TITLE};

pub(crate) struct StatusTray {
    tray: Tray,
    badge: StatusBadge,
}

fn icon(badge: StatusBadge) -> Result<TrayIcon, TrayError> {
    let bytes: &[u8] = match badge {
        StatusBadge::Connected => {
            include_bytes!("../assets/tray-connected.png")
        }
        StatusBadge::Disconnected => include_bytes!("../assets/tray-idle.png"),
        StatusBadge::Stale | StatusBadge::Unavailable => {
            include_bytes!("../assets/tray-error.png")
        }
        StatusBadge::Checking
        | StatusBadge::Connecting
        | StatusBadge::Validating
        | StatusBadge::Reconnecting
        | StatusBadge::Disconnecting => {
            include_bytes!("../assets/tray-busy.png")
        }
    };
    TrayIcon::from_png(bytes)
}

fn menu(badge: StatusBadge) -> Vec<TrayItem> {
    vec![
        TrayItem::action("status", badge.label()).enabled(false),
        TrayItem::Separator,
        TrayItem::action("open", "Show P2S Tray"),
        TrayItem::action("hide", "Hide window"),
        TrayItem::Separator,
        TrayItem::action("quit", "Quit P2S Tray"),
    ]
}

impl StatusTray {
    pub(crate) fn new(app: AppHandle<Controller>) -> Result<Self, TrayError> {
        let badge = StatusBadge::Checking;
        let spec =
            TraySpec::new(env!("CARGO_PKG_NAME"), WINDOW_TITLE, icon(badge)?)
                .tooltip(badge.label())
                .menu(menu(badge));
        let tray = Tray::new(spec, move |event| match event {
            TrayEvent::Activate { token: Some(token) } => app.activate(token),
            TrayEvent::Activate { token: None } => app.open(),
            TrayEvent::Menu(id) => match id.as_str() {
                "open" => app.open(),
                "hide" => app.close(),
                "quit" => app.quit(),
                _ => {}
            },
            _ => {}
        })?;

        Ok(Self { tray, badge })
    }

    pub(crate) fn visible(&self) -> bool {
        self.tray.host_shown() == Some(true)
    }

    pub(crate) fn update(&mut self, badge: StatusBadge) {
        if self.badge == badge {
            return;
        }

        self.badge = badge;
        self.tray.set_tooltip(badge.label());
        self.tray.set_menu(menu(badge));
        if let Err(err) = icon(badge).and_then(|icon| self.tray.set_icon(icon))
        {
            eprintln!("Could not update the tray icon: {err}");
        }
    }
}

#[test]
fn tray_icons_distinguish_connection_states() -> Result<(), TrayError> {
    use StatusBadge::*;

    let icons = [
        icon(Disconnected)?,
        icon(Connected)?,
        icon(Connecting)?,
        icon(Unavailable)?,
    ];
    for (index, current) in icons.iter().enumerate() {
        assert!(!icons[..index].contains(current));
    }
    assert_eq!(icon(Reconnecting)?, icon(Connecting)?);
    assert_eq!(icon(Stale)?, icon(Unavailable)?);
    Ok(())
}
