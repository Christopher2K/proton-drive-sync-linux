import { StatusDot } from "@app/components/status-dot";
import { Typography } from "@app/components/typography";
import { layout, spacing } from "@app/styles/theme";
import { split, View } from "nsh";
import type { StyleProp, ViewStyle } from "nsh/types";
import { BrandBlock } from "./brand-block";
import { PROTON_DISCLOSURE } from "./copy";

/** Splash surface properties. */
export type SplashProps = {
  /** Engine startup status; defaults to the current MyGo copy. */
  status?: string;
  /** Product name override. */
  title?: string;
  /** Product tagline override. */
  tagline?: string;
  /** Third-party disclosure; defaults to the required Proton notice. */
  disclosure?: string;
  /** Native styles applied after the splash defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Centered startup surface shown while the engine is starting. */
export const Splash = (props: SplashProps) => {
  const [splash, rest] = split(props, [
    "status",
    "title",
    "tagline",
    "disclosure",
    "style",
  ]);

  return (
    <View
      {...rest}
      testID="splash"
      style={[
        {
          flex: 1,
          minHeight: 0,
          alignItems: "center",
          justifyContent: "center",
          gap: spacing.md,
          padding: spacing.xl,
        },
        splash.style,
      ]}
    >
      <BrandBlock title={splash.title} tagline={splash.tagline} />
      <StatusDot
        tone="accent"
        label={splash.status ?? "Starting the sync engine…"}
      />
      <Typography
        variant="caption"
        tone="faint"
        style={{
          maxWidth: layout.splashDisclosureMaxWidth,
          textAlign: "center",
        }}
      >
        {splash.disclosure ?? PROTON_DISCLOSURE}
      </Typography>
    </View>
  );
};
