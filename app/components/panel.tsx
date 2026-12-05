import { radii, spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import type { StyleProp, ViewProps, ViewStyle } from "nsh/types";

/** Shared surface properties. */
export type PanelProps = Omit<ViewProps, "style"> & {
  /** Inner spacing; defaults to the large spacing token. */
  padding?: number;
  /** Native styles applied after the panel's defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Card-like surface using the shell's semantic tokens. */
export const Panel = (props: PanelProps) => {
  const [panel, rest] = split(props, ["padding", "style"]);

  return (
    <View
      {...rest}
      style={[
        {
          minWidth: 0,
          borderWidth: 1,
          borderStyle: "solid",
          borderColor: token("border"),
          borderRadius: radii[12],
          backgroundColor: token("card"),
          padding: panel.padding ?? spacing.lg,
        },
        panel.style,
      ]}
    >
      {props.children}
    </View>
  );
};
