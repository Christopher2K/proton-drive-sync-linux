import { Page } from "@app/components/page";
import { Panel } from "@app/components/panel";
import { Typography } from "@app/components/typography";
import { spacing } from "@app/styles/theme";
import { appInfo, token, View } from "nsh";

const StatusRow = (props: { label: string; value: string }) => (
  <View
    style={{
      flexDirection: "row",
      justifyContent: "space-between",
      alignItems: "flex-start",
      gap: spacing.md,
      paddingVertical: spacing.xs,
      borderBottomWidth: 1,
      borderStyle: "solid",
      borderColor: token("border"),
    }}
  >
    <Typography variant="body" tone="muted">
      {props.label}
    </Typography>
    <Typography variant="body" style={{ flexShrink: 1, textAlign: "right" }}>
      {props.value}
    </Typography>
  </View>
);

/** Static proof of the NSH shell foundation; no product behavior lives here. */
export const FoundationPage = () => {
  const info = appInfo();

  return (
    <Page
      title="Foundation shell"
      description="The NSH 0.7.2 desktop shell, window lifecycle, and tray surface. Product screens and the sync engine are intentionally not part of this spike."
    >
      <Panel style={{ gap: spacing.md }}>
        <Typography variant="heading">Foundation status</Typography>
        <View style={{ gap: spacing.xxs }}>
          <StatusRow label="Application id" value={info.id ?? "unconfigured"} />
          <StatusRow
            label="Product version"
            value={info.version ?? "unconfigured"}
          />
          <StatusRow label="Shell runtime" value="NSH 0.7.2" />
          <StatusRow
            label="Lifecycle"
            value="single instance · close hides to tray · explicit quit"
          />
          <StatusRow
            label="Sync engine"
            value="Not connected (native integration pending)"
          />
        </View>
      </Panel>

      <Panel
        style={{
          gap: spacing.xs,
          backgroundColor: token("inset"),
        }}
      >
        <Typography variant="heading">Integration boundary</Typography>
        <Typography variant="body" tone="muted">
          Closing the window hides it to the tray; a second launch or the
          tray&apos;s Open action shows and focuses it again. Quit is explicit,
          and sync actions remain disabled until the Rust native lane exposes
          the Rust sync engine.
        </Typography>
        <Typography variant="caption" tone="faint">
          This is a third-party application not officially supported by Proton.
        </Typography>
      </Panel>
    </Page>
  );
};
