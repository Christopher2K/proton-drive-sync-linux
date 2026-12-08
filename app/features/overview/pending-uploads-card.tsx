import { Button } from "@app/components/button";
import { Card } from "@app/components/card";
import { Modal } from "@app/components/modal";
import { Typography } from "@app/components/typography";
import { radii, spacing } from "@app/styles/theme";
import { signal, token, View } from "nsh";

/** Pending-upload list properties. */
export type PendingUploadsCardProps = {
  /** Dirty upload paths, ordered by path. */
  paths: readonly string[];

  /** Retries one upload by root-relative path. */
  onRetry: (path: string) => void;

  /** Deletes one local file by root-relative path. */
  onDelete: (path: string) => void;
};

const messageOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

/** Pending paths with per-file retry and confirmed local-delete actions. */
export const PendingUploadsCard = (props: PendingUploadsCardProps) => {
  const deleteTarget = signal<string | null>(null);
  const actionError = signal("");

  const retry = (path: string): void => {
    actionError.set("");
    try {
      props.onRetry(path);
    } catch (error) {
      actionError.set(`Could not retry upload: ${messageOf(error)}`);
    }
  };

  const requestDelete = (path: string): void => {
    actionError.set("");
    deleteTarget.set(path);
  };

  const cancelDelete = (): void => {
    actionError.set("");
    deleteTarget.set(null);
  };

  const confirmDelete = (): void => {
    const path = deleteTarget();
    if (path === null) return;
    actionError.set("");
    try {
      props.onDelete(path);
      deleteTarget.set(null);
    } catch (error) {
      actionError.set(`Could not delete local file: ${messageOf(error)}`);
    }
  };

  return (
    <Card
      testID="pending-uploads"
      title="Pending uploads"
      description="These local files have not finished syncing"
    >
      <View style={{ gap: spacing.xs }}>
        <Each of={props.paths} key={(path) => path}>
          {(path) => (
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                gap: spacing.sm,
                padding: spacing.sm,
                borderRadius: radii[8],
                backgroundColor: token("inset"),
              }}
            >
              <View style={{ flex: 1, minWidth: 0, gap: spacing.xxs }}>
                <Typography variant="body" style={{ numberOfLines: 2 }}>
                  {path()}
                </Typography>
                <Typography variant="caption" tone="muted">
                  Waiting to sync
                </Typography>
              </View>
              <View
                style={{
                  flexDirection: "row",
                  alignItems: "center",
                  gap: spacing.xs,
                }}
              >
                <Button
                  testID={`pending-retry-${path()}`}
                  accessibilityLabel={`Retry sync for ${path()}`}
                  label="Retry sync"
                  size="sm"
                  tone="secondary"
                  onPress={() => retry(path())}
                />
                <Button
                  testID={`pending-delete-${path()}`}
                  accessibilityLabel={`Delete local file ${path()}`}
                  label="Delete"
                  size="sm"
                  tone="ghost"
                  onPress={() => requestDelete(path())}
                />
              </View>
            </View>
          )}
        </Each>
      </View>
      <If when={actionError() !== "" && deleteTarget() === null}>
        <Typography variant="caption" tone="danger">
          {actionError()}
        </Typography>
      </If>

      <If when={deleteTarget() !== null}>
        <Modal
          open
          testID="pending-delete-dialog"
          title="Delete local file?"
          width={460}
          onClose={cancelDelete}
          actions={
            <View style={{ flexDirection: "row", gap: spacing.sm }}>
              <Button
                testID="pending-delete-confirm"
                label="Delete local file"
                tone="danger"
                onPress={confirmDelete}
              />
              <Button
                testID="pending-delete-cancel"
                label="Cancel"
                tone="secondary"
                onPress={cancelDelete}
              />
            </View>
          }
        >
          <Typography variant="body" style={{ numberOfLines: 3 }}>
            {deleteTarget() ?? ""}
          </Typography>
          <Typography variant="body" tone="muted">
            This deletes the local file and removes its pending upload. Any copy
            already in Drive is kept.
          </Typography>
          <If when={actionError() !== ""}>
            <Typography variant="caption" tone="danger">
              {actionError()}
            </Typography>
          </If>
        </Modal>
      </If>
    </Card>
  );
};
