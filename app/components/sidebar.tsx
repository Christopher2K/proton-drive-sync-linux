import { StatusDot } from "@app/components/status-dot";
import { Typography } from "@app/components/typography";
import { activePage, navigate, type PageId } from "@app/routing";
import { accountLabel, badge, type VisualTone } from "@app/store/selectors";
import { select } from "@app/store/store";
import { layout, radii, spacing } from "@app/styles/theme";
import { token, View } from "nsh";
import { Button } from "nsh/base";

const dotTone = (tone: VisualTone) =>
  tone === "faint"
    ? "muted"
    : (tone as "muted" | "accent" | "success" | "warning" | "danger");

const NavItem = (props: { id: PageId; label: string }) => {
  const selected = () => activePage() === props.id;

  return (
    <Button
      testID={`nav-${props.id}`}
      accessibilityLabel={props.label}
      selected={selected()}
      onPress={() => navigate(props.id)}
      style={{
        display: "flex",
        flexDirection: "row",
        alignItems: "center",
        justifyContent: "flex-start",
        width: "100%",
        paddingHorizontal: spacing.sm,
        paddingVertical: spacing.sm,
        borderWidth: 1,
        borderStyle: "solid",
        borderColor: selected() ? token("sidebar-ring") : "transparent",
        borderRadius: radii[8],
        backgroundColor: selected() ? token("sidebar-accent") : "transparent",
      }}
      hoverStyle={{
        backgroundColor: token("sidebar-accent"),
        cursor: "pointer",
      }}
      focusVisibleStyle={{
        outlineWidth: 2,
        outlineStyle: "solid",
        outlineColor: token("sidebar-ring"),
        outlineOffset: 2,
      }}
    >
      <Typography
        variant="body"
        tone={selected() ? "default" : "muted"}
        weight={selected() ? "semibold" : "regular"}
      >
        {props.label}
      </Typography>
    </Button>
  );
};

/** Sidebar properties. */
type SidebarProps = {
  /** Application version from the native crate metadata. */
  version: string;
};

/** Product identity, page navigation, and the shared engine status. */
export const Sidebar = (props: SidebarProps) => {
  const status = () => select(badge);

  return (
    <View
      style={{
        width: layout.sidebarWidth,
        height: "100%",
        flexShrink: 0,
        gap: spacing.xl,
        paddingHorizontal: spacing.md,
        paddingVertical: spacing.xl,
        backgroundColor: token("sidebar"),
        borderRightWidth: 1,
        borderStyle: "solid",
        borderColor: token("sidebar-border"),
      }}
    >
      <View style={{ gap: spacing.xxs, paddingHorizontal: spacing.xs }}>
        <Typography variant="title">Proton Drive Sync</Typography>
        <Typography variant="caption" tone="muted">
          Unofficial Linux client
        </Typography>
      </View>

      <View
        role="navigation"
        accessibilityLabel="Primary navigation"
        style={{ gap: spacing.xxs }}
      >
        <NavItem id="overview" label="Overview" />
        <NavItem id="activity" label="Activity" />
        <NavItem id="conflicts" label="Conflicts" />
        <NavItem id="settings" label="Settings" />
      </View>

      <View style={{ flex: 1 }} />

      <View style={{ gap: spacing.sm }}>
        <View
          style={{
            gap: spacing.xs,
            padding: spacing.sm,
            borderWidth: 1,
            borderStyle: "solid",
            borderColor: token("border"),
            borderRadius: radii[10],
            backgroundColor: token("card"),
          }}
        >
          <StatusDot label={status().text} tone={dotTone(status().tone)} />
          <Typography variant="caption" tone="muted">
            {select(accountLabel)}
          </Typography>
        </View>
        <View
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            paddingHorizontal: spacing.xs,
          }}
        >
          <Typography testID="sidebar-version" variant="caption" tone="faint">
            {`v${props.version}`}
          </Typography>
          <Typography variant="caption" tone="faint">
            Linux
          </Typography>
        </View>
      </View>
    </View>
  );
};
