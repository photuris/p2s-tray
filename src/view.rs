use rune::{
    Color, Cx, El, LiveRegion, TextStyle, Tx, col, el, oklch, row, spacer,
    text, tok,
};

use crate::{
    Controller, NoticeKind, PrimaryAction, StatusBadge, WINDOW_TITLE,
};

pub const KEY_STATUS_BADGE: &str = "status-badge";
pub const KEY_SUMMARY_CARD: &str = "summary-card";
pub const KEY_SUBJECT_LABEL: &str = "subject-label";
pub const KEY_SUBJECT_DETAIL: &str = "subject-detail";
pub const KEY_STATUS_MESSAGE: &str = "status-message";
pub const KEY_CHOOSE_PROFILE: &str = "choose-profile";
pub const KEY_REFRESH_STATUS: &str = "refresh-status";
pub const KEY_PRIMARY_ACTION: &str = "primary-action";

pub fn view(state: &Controller, cx: &mut Cx<Controller>) -> El {
    let dark = cx.system_dark();
    let theme = tok::theme(dark);
    let focus_color = focus_ring_color(dark);

    let badge = state.status_badge();
    let badge_dot = badge_color(badge, dark, &theme);

    let header = row()
        .w_full()
        .min_w(0.0)
        .items_center()
        .justify_between()
        .gap(tok::space::S2)
        .child(
            text(WINDOW_TITLE)
                .font(TextStyle::new(16.0, 600.0))
                .color(theme.text),
        )
        .child(
            row()
                .key(KEY_STATUS_BADGE)
                .role("status")
                .label(format!("VPN status: {}", badge.label()))
                .live_region(LiveRegion::Polite)
                .items_center()
                .gap(6.0)
                .px(10.0)
                .py(4.0)
                .radius(999.0)
                .fill(theme.card)
                .border(1.0, theme.card_border)
                .child(el().size(8.0, 8.0).radius(4.0).fill(badge_dot))
                .child(
                    text(badge.label())
                        .font(tok::type_::LABEL)
                        .color(theme.text),
                ),
        );

    let subject_label = state.subject_label();
    let subject_detail = state.subject_detail();
    let (message_text, message_kind) = state.guidance_message();
    let message_color = match message_kind {
        NoticeKind::Info => theme.text_secondary,
        NoticeKind::Warning => warning_text_color(dark),
        NoticeKind::Error => error_text_color(dark),
    };
    let message_role = match message_kind {
        NoticeKind::Error => "alert",
        NoticeKind::Info | NoticeKind::Warning => "status",
    };
    let message_live = match message_kind {
        NoticeKind::Error => LiveRegion::Assertive,
        NoticeKind::Info | NoticeKind::Warning => LiveRegion::Polite,
    };

    let mut summary = col()
        .key(KEY_SUMMARY_CARD)
        .w_full()
        .min_w(0.0)
        .min_h(0.0)
        .grow(1.0)
        .padding(12.0)
        .gap(4.0)
        .radius(tok::radius::LG)
        .fill(theme.card)
        .border(1.0, theme.card_border)
        .child(
            el().key(KEY_SUBJECT_LABEL)
                .role("text")
                .label(subject_label.clone())
                .w_full()
                .min_w(0.0)
                .child(
                    text(subject_label)
                        .font(TextStyle::new(14.0, 600.0))
                        .color(theme.text)
                        .w_full()
                        .truncate_middle(),
                ),
        );

    if let Some(detail) = subject_detail {
        summary = summary.child(
            el().key(KEY_SUBJECT_DETAIL)
                .role("text")
                .label(detail.clone())
                .w_full()
                .min_w(0.0)
                .child(
                    text(detail)
                        .font(tok::type_::LABEL)
                        .color(theme.text_secondary)
                        .w_full()
                        .truncate_middle(),
                ),
        );
    }

    summary = summary.child(
        el().key(KEY_STATUS_MESSAGE)
            .role(message_role)
            .label(message_text.clone())
            .live_region(message_live)
            .w_full()
            .min_w(0.0)
            .pt(2.0)
            .child(
                text(message_text)
                    .font(tok::type_::BODY)
                    .color(message_color)
                    .w_full()
                    .wrap()
                    .max_lines(3),
            ),
    );

    let primary = state.primary_action();
    let refresh_enabled = state.can_refresh();

    let refresh_btn = secondary_button(
        KEY_REFRESH_STATUS,
        "Refresh",
        refresh_enabled,
        &theme,
        focus_color,
        |s: &mut Controller, _tx: &mut Tx| s.request_refresh(),
    );

    let primary_btn = primary_button(
        KEY_PRIMARY_ACTION,
        primary.label(),
        primary.is_enabled(),
        &theme,
        focus_color,
        |s: &mut Controller, tx: &mut Tx| s.activate_primary(tx),
    );

    let mut actions =
        row().w_full().min_w(0.0).items_center().gap(tok::space::S2);

    if state.selected_profile().is_some() {
        let choose_btn = secondary_button(
            KEY_CHOOSE_PROFILE,
            "Change profile",
            state.can_choose_profile(),
            &theme,
            focus_color,
            |s: &mut Controller, tx: &mut Tx| s.open_profile_picker(tx),
        );
        actions = actions.child(choose_btn);
    }

    actions = actions
        .child(refresh_btn)
        .child(spacer())
        .child(primary_btn);

    col()
        .w_full()
        .h_full()
        .padding(16.0)
        .gap(12.0)
        .fill(theme.bg)
        .child(header)
        .child(summary)
        .child(actions)
}

fn primary_button(
    key: &'static str,
    label: &'static str,
    enabled: bool,
    theme: &tok::Theme,
    focus_color: Color,
    handler: fn(&mut Controller, &mut Tx),
) -> El {
    let fill = if enabled {
        theme.text
    } else {
        theme.control_off
    };
    let fg = if enabled {
        theme.bg
    } else {
        theme.text_secondary
    };
    let mut btn = el()
        .key(key)
        .role("button")
        .label(label)
        .h(36.0)
        .px(14.0)
        .radius(tok::radius::MD)
        .center()
        .fill(fill)
        .focus_ring(2.0, 2.0, focus_color)
        .child(text(label).font(tok::type_::TITLE).color(fg));

    if enabled {
        btn = btn
            .focusable(true)
            .press_on_return()
            .hover_fill(theme.text_secondary)
            .press_fill(theme.text_secondary)
            .on_press(handler);
    } else {
        btn = btn.disabled(true);
    }
    btn
}

fn secondary_button(
    key: &'static str,
    label: &'static str,
    enabled: bool,
    theme: &tok::Theme,
    focus_color: Color,
    handler: fn(&mut Controller, &mut Tx),
) -> El {
    let fg = if enabled {
        theme.text
    } else {
        theme.text_secondary
    };
    let mut btn = el()
        .key(key)
        .role("button")
        .label(label)
        .h(36.0)
        .px(10.0)
        .radius(tok::radius::MD)
        .center()
        .fill(theme.card)
        .border(1.0, theme.card_border)
        .focus_ring(2.0, 2.0, focus_color)
        .child(text(label).font(tok::type_::LABEL).color(fg));

    if enabled {
        btn = btn
            .focusable(true)
            .press_on_return()
            .hover_fill(theme.hover)
            .press_fill(theme.press)
            .on_press(handler);
    } else {
        btn = btn.disabled(true);
    }
    btn
}

fn focus_ring_color(dark: bool) -> Color {
    if dark {
        oklch(0.72, 0.14, 245.0)
    } else {
        oklch(0.52, 0.16, 245.0)
    }
}

fn badge_color(badge: StatusBadge, dark: bool, theme: &tok::Theme) -> Color {
    match badge {
        StatusBadge::Checking | StatusBadge::Disconnected => {
            theme.text_secondary
        }
        StatusBadge::Validating => focus_ring_color(dark),
        StatusBadge::Connected => {
            if dark {
                oklch(0.72, 0.14, 148.0)
            } else {
                oklch(0.54, 0.14, 148.0)
            }
        }
        StatusBadge::Connecting
        | StatusBadge::Reconnecting
        | StatusBadge::Disconnecting
        | StatusBadge::Stale => warning_text_color(dark),
        StatusBadge::Unavailable => error_text_color(dark),
    }
}

fn warning_text_color(dark: bool) -> Color {
    if dark {
        oklch(0.78, 0.12, 75.0)
    } else {
        oklch(0.54, 0.13, 68.0)
    }
}

fn error_text_color(dark: bool) -> Color {
    if dark {
        oklch(0.74, 0.15, 25.0)
    } else {
        oklch(0.52, 0.16, 25.0)
    }
}

impl PrimaryAction {
    pub fn label(self) -> &'static str {
        match self {
            Self::Checking => "Checking…",
            Self::ChooseProfile => "Choose profile",
            Self::Connect => "Connect",
            Self::ValidatingProfile => "Validating…",
            Self::Connecting => "Connecting…",
            Self::Disconnect => "Disconnect",
            Self::CleanUp => "Clean up",
            Self::RetryDisconnect => "Retry disconnect",
            Self::Disconnecting => "Disconnecting…",
            Self::Unavailable => "Unavailable",
        }
    }

    pub fn is_enabled(self) -> bool {
        matches!(
            self,
            Self::ChooseProfile
                | Self::Connect
                | Self::Disconnect
                | Self::CleanUp
                | Self::RetryDisconnect
        )
    }
}
