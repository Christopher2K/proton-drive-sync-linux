import { Typography } from "@app/components/typography";
import { radii, spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import type { StyleProp, ViewStyle } from "nsh/types";
import { APP_TAGLINE, APP_TITLE } from "./copy";

/** Product identity block properties. */
export type BrandBlockProps = {
  /** Product name; defaults to the application title. */
  title?: string;
  /** Short product description. */
  tagline?: string;
  /** Native styles applied after the brand block defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Mark and product name shared by the startup surfaces. */
export const BrandBlock = (props: BrandBlockProps) => {
  const [brand, rest] = split(props, ["title", "tagline", "style"]);

  return (
    <View
      {...rest}
      style={[
        {
          flexDirection: "row",
          alignItems: "center",
          gap: spacing.sm,
        },
        brand.style,
      ]}
    >
      <View
        accessibilityElementsHidden
        style={{
          width: 38,
          height: 38,
          alignItems: "center",
          justifyContent: "center",
          borderRadius: radii[10],
          backgroundColor: token("primary"),
        }}
      >
        <View
          style={{
            width: 17,
            height: 17,
            borderWidth: 2,
            borderStyle: "solid",
            borderColor: token("primary-foreground"),
            borderRadius: radii.pill,
          }}
        />
      </View>
      <View style={{ gap: spacing.xxs }}>
        <Typography variant="title">{brand.title ?? APP_TITLE}</Typography>
        <Typography variant="caption" tone="muted">
          {brand.tagline ?? APP_TAGLINE}
        </Typography>
      </View>
    </View>
  );
};
