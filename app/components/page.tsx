import { Typography } from "@app/components/typography";
import { layout, spacing } from "@app/styles/theme";
import { Scroll, token, View } from "nsh";
import type { ViewProps } from "nsh/types";

/** Shared page header and content area properties. */
export type PageProps = {
  /** Page heading. */
  title: string;
  /** Supporting copy below the heading. */
  description?: string;
  /** Page body. */
  children?: ViewProps["children"];
};

/** Header and body wrapper shared by the shell's foundation pages. */
export const Page = (props: PageProps) => (
  <View
    style={{
      flex: 1,
      minWidth: 0,
      height: "100%",
      gap: spacing.lg,
      padding: layout.pagePadding,
      backgroundColor: token("background"),
    }}
  >
    <View style={{ gap: spacing.xxs, maxWidth: layout.contentMaxWidth }}>
      <Typography variant="title">{props.title}</Typography>
      {props.description && (
        <Typography variant="body" tone="muted">
          {props.description}
        </Typography>
      )}
    </View>
    <Scroll
      style={{ flex: 1, minHeight: 0 }}
      contentStyle={{
        gap: spacing.lg,
        maxWidth: layout.contentMaxWidth,
        paddingBottom: spacing.md,
      }}
    >
      {props.children}
    </Scroll>
  </View>
);
