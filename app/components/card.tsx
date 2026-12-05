import { radii, spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import type { StyleProp, ViewProps, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Grouped content surface properties. */
export type CardProps = Omit<ViewProps, "style" | "children"> & {
  /** Optional card heading. */
  title?: string;
  /** Optional supporting copy below the heading. */
  description?: string;
  /** Optional trailing header actions. */
  actions?: ViewProps["children"];
  /** Inner spacing; defaults to the large spacing token. */
  padding?: number;
  /** Native styles applied after the card defaults. */
  style?: StyleProp<ViewStyle>;
  /** Native styles applied to the content area. */
  contentStyle?: StyleProp<ViewStyle>;
  /** Card body. */
  children?: ViewProps["children"];
};

const hasHeader = (card: Omit<CardProps, "style" | "children">) =>
  Boolean(card.title || card.description || card.actions);

/** Shared bordered surface with an optional title/actions header. */
export const Card = (props: CardProps) => {
  const [card, rest] = split(props, [
    "title",
    "description",
    "actions",
    "padding",
    "style",
    "contentStyle",
    "children",
  ]);

  return (
    <View
      {...rest}
      style={[
        {
          minWidth: 0,
          minHeight: 0,
          borderWidth: 1,
          borderStyle: "solid",
          borderColor: token("border"),
          borderRadius: radii[12],
          backgroundColor: token("card"),
          overflow: "hidden",
        },
        card.style,
      ]}
    >
      <If when={hasHeader(card)}>
        <View
          style={{
            flexShrink: 0,
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            gap: spacing.md,
            paddingHorizontal: spacing.lg,
            paddingVertical: spacing.md,
            borderBottomWidth: 1,
            borderStyle: "solid",
            borderColor: token("border"),
          }}
        >
          <View style={{ flexShrink: 1, gap: spacing.xxs }}>
            <If when={card.title}>
              <Typography variant="heading">{card.title}</Typography>
            </If>
            <If when={card.description}>
              <Typography variant="caption" tone="muted">
                {card.description}
              </Typography>
            </If>
          </View>
          {card.actions}
        </View>
      </If>
      <View
        style={[
          {
            flex: 1,
            minHeight: 0,
            padding: card.padding ?? spacing.lg,
          },
          card.contentStyle,
        ]}
      >
        {card.children}
      </View>
    </View>
  );
};
