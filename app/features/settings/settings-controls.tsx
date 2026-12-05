import { Button } from "@app/components/button";
import { Pill } from "@app/components/pill";
import { Typography } from "@app/components/typography";
import { fontSizes, radii, spacing } from "@app/styles/theme";
import { token, View } from "nsh";
import { Input } from "nsh/base";

/** One selectable sync-mode card. */
export type ModeOptionProps = {
  /** Stable test id for the option. */
  testID: string;
  /** Option heading. */
  title: string;
  /** Supporting copy. */
  detail: string;
  /** Whether the engine reports this mode as effective. */
  selected: boolean;
  /** Whether the option can be chosen now. */
  disabled: boolean;
  /** Ask the caller to open the mode-switch confirmation. */
  onPress: () => void;
};

/** Selectable mode row with an Active marker and supporting copy. */
export const ModeOption = (props: ModeOptionProps) => (
  <Button
    testID={props.testID}
    accessibilityLabel={props.title}
    disabled={props.disabled}
    tone="secondary"
    onPress={props.onPress}
    style={{
      height: "auto",
      minHeight: 64,
      alignItems: "flex-start",
      justifyContent: "flex-start",
      padding: spacing.sm,
      borderRadius: radii[8],
      borderColor: token(props.selected ? "primary" : "border"),
      backgroundColor: token(props.selected ? "inset" : "card"),
    }}
    hoverStyle={{ backgroundColor: token("accent") }}
  >
    <View
      style={{
        flex: 1,
        gap: spacing.xxs,
        alignItems: "stretch",
      }}
    >
      <View
        style={{
          flexDirection: "row",
          alignItems: "center",
          justifyContent: "space-between",
          gap: spacing.sm,
        }}
      >
        <Typography variant="body">{props.title}</Typography>
        <If when={props.selected}>
          <Pill label="Active" tone="success" />
        </If>
      </View>
      <Typography variant="caption" tone="muted" style={{ textAlign: "left" }}>
        {props.detail}
      </Typography>
    </View>
  </Button>
);

/** One cache-cap preset chip. */
export type CachePresetProps = {
  /** Stable test id for the preset. */
  testID: string;
  /** Preset label. */
  label: string;
  /** Whether this preset is the effective cap. */
  active: boolean;
  /** Whether the preset can be applied now. */
  disabled: boolean;
  /** Apply the preset. */
  onPress: () => void;
};

/** Compact cache-cap control. */
export const CachePreset = (props: CachePresetProps) => (
  <Button
    testID={props.testID}
    label={props.label}
    size="sm"
    tone={props.active ? "primary" : "secondary"}
    disabled={props.disabled}
    onPress={props.onPress}
  />
);

/** Props for the folder text input. */
export type FolderInputProps = {
  /** Current draft. */
  value: string;
  /** Draft changed. */
  onChange: (value: string) => void;
  /** Return pressed. */
  onSubmit: () => void;
  /** Whether the field currently fails validation. */
  invalid: boolean;
  /** Whether the field can be edited. */
  disabled: boolean;
};

/** Themed single-line folder path input. */
export const FolderInput = (props: FolderInputProps) => (
  <Input
    testID="settings-folder-input"
    accessibilityLabel="Folder path"
    value={props.value}
    placeholder="~/ProtonDrive"
    disabled={props.disabled}
    onChange={(event) => props.onChange(event.value)}
    onSubmit={() => props.onSubmit()}
    submitBehavior="blurAndSubmit"
    style={{
      width: "100%",
      paddingHorizontal: spacing.sm,
      paddingVertical: spacing.xs,
      borderWidth: 1,
      borderStyle: "solid",
      borderColor: token(props.invalid ? "destructive" : "input"),
      borderRadius: radii[8],
      backgroundColor: token("inset"),
      color: token("foreground"),
      fontSize: fontSizes[13],
    }}
  />
);
