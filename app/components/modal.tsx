import { radii, spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import { Dialog, type DialogProps } from "nsh/base";
import type { StyleProp, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Modal surface properties. */
export type ModalProps = Omit<DialogProps, "style" | "children" | "role"> & {
  /** Title shown at the top of the modal and read by assistive technologies. */
  title: string;
  /** Optional supporting copy below the title. */
  description?: string;
  /** Optional trailing action row inside the surface. */
  actions?: DialogProps["children"];
  /** Surface width in points; defaults to the login card width. */
  width?: number;
  /** Native styles applied to the modal surface after the defaults. */
  style?: StyleProp<ViewStyle>;
  /** Native styles applied to the body area. */
  bodyStyle?: StyleProp<ViewStyle>;
  /** Modal body. */
  children?: DialogProps["children"];
};

/** Dialog-backed modal surface; behavior and open state stay with the caller. */
export const Modal = (props: ModalProps) => {
  const [modal, rest] = split(props, [
    "title",
    "description",
    "actions",
    "width",
    "style",
    "bodyStyle",
    "backdropStyle",
    "accessibilityLabel",
    "accessibilityDescription",
    "onClose",
    "onCancel",
    "children",
  ]);
  const cancel = () => (modal.onCancel ?? modal.onClose)?.();

  return (
    <Dialog
      {...rest}
      accessibilityLabel={modal.accessibilityLabel ?? modal.title}
      accessibilityDescription={
        modal.accessibilityDescription ?? modal.description
      }
      onCancel={cancel}
      backdropStyle={[
        {
          backgroundColor: token("background"),
          opacity: 0.82,
        },
        modal.backdropStyle,
      ]}
      style={[
        {
          // Layout-based centering keeps native pointer hit-testing aligned.
          position: "absolute",
          top: 0,
          right: 0,
          bottom: 0,
          left: 0,
          margin: "auto",
          width: modal.width ?? 460,
          height: "fit-content",
          maxWidth: "92%",
          maxHeight: "92%",
          gap: spacing.md,
          padding: modalPadding,
          borderWidth: 1,
          borderStyle: "solid",
          borderColor: token("border"),
          borderRadius: radii[14],
          backgroundColor: token("card"),
        },
        modal.style,
      ]}
    >
      <View style={{ gap: spacing.xxs }}>
        <Typography variant="heading">{modal.title}</Typography>
        <If when={modal.description}>
          <Typography variant="caption" tone="muted">
            {modal.description}
          </Typography>
        </If>
      </View>
      <View style={[{ gap: spacing.sm }, modal.bodyStyle]}>
        {modal.children}
      </View>
      <If when={modal.actions}>
        <View
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "flex-end",
            gap: spacing.sm,
          }}
        >
          {modal.actions}
        </View>
      </If>
    </Dialog>
  );
};

const modalPadding = spacing.xl;
