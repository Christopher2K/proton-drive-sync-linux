import { Page } from "@app/components/page";
import { Panel } from "@app/components/panel";
import { Typography } from "@app/components/typography";
import { spacing } from "@app/styles/theme";

/**
 * Placeholder reached from the tray. It proves navigation and window
 * restoration without implementing product preferences or a fake bridge.
 */
export const PreferencesPage = () => (
  <Page
    title="Preferences"
    description="This placeholder proves tray navigation and window lifecycle only. Real preferences arrive with the native integration lane."
  >
    <Panel style={{ gap: spacing.sm }}>
      <Typography variant="heading">Native integration pending</Typography>
      <Typography variant="body" tone="muted">
        Sync folder, cache cap, sync mode, and account preferences stay owned by
        the Rust sync engine and native adapter. This shell does not fake those APIs.
      </Typography>
      <Typography variant="caption" tone="faint">
        No settings are read or written by this spike.
      </Typography>
    </Panel>
  </Page>
);
