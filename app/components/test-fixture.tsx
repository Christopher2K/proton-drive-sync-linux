import {
  Banner,
  Button,
  Card,
  EmptyState,
  FieldRow,
  Modal,
  Pill,
  StatusDot,
  Typography,
} from "@app/components";
import { spacing } from "@app/styles/theme";
import { mount, signal, token, View } from "nsh";
import { Window } from "nsh/desktop";

const reactiveLabel = signal("Reactive one");
const reactiveColor = signal("#224466");
const modalOpen = signal(false);

function ComponentFixture() {
  return (
    <View
      testID="component-fixture"
      style={{
        flex: 1,
        gap: spacing.xs,
        padding: spacing.md,
        backgroundColor: token("background"),
      }}
    >
      <Typography testID="typography-caller" style={{ color: "#ff0000" }}>
        Caller typography
      </Typography>
      <Button
        testID="button-caller"
        label="Caller button"
        style={{ backgroundColor: "#00ff00" }}
      />
      <Button
        testID="button-hover"
        label="Hover button"
        style={{ backgroundColor: "#111111" }}
        hoverStyle={{ backgroundColor: "#123456" }}
      />
      <Button
        testID="button-rest"
        label="Rest"
        accessibilityLabel="Rest label"
        role="link"
      />
      <Card
        testID="card-caller"
        style={{ backgroundColor: "#0000ff" }}
        contentStyle={{ padding: spacing.xs }}
      >
        <Typography testID="card-text">Caller card</Typography>
      </Card>
      <Card
        testID="card-header"
        title="Card title"
        description="Card description"
        actions={<Pill label="Ready" />}
      >
        <Typography>Card body</Typography>
      </Card>
      <Banner
        testID="banner-caller"
        title="Banner title"
        message="Banner message"
        tone="warning"
        style={{ backgroundColor: "#00ffff" }}
      />
      <Pill
        testID="pill-caller"
        label="Synced"
        tone="success"
        style={{ backgroundColor: "#ff00ff" }}
      />
      <StatusDot
        testID="dot-caller"
        label="Status text"
        tone="warning"
        style={{ backgroundColor: "#ff8800" }}
      />
      <FieldRow
        testID="field-caller"
        label="Folder"
        value="/home/me/ProtonDrive"
        style={{ backgroundColor: "#8800ff" }}
      />
      <EmptyState
        testID="empty-caller"
        title="Nothing here"
        description="Quiet"
        style={{ backgroundColor: "#008800" }}
      />
      <View
        style={{
          flexDirection: "row",
          alignItems: "center",
          gap: spacing.sm,
        }}
      >
        <Button
          testID="advance"
          label="Advance"
          size="sm"
          onPress={() => reactiveLabel.set("Reactive two")}
        />
        <Button
          testID="recolor"
          label="Recolor"
          size="sm"
          onPress={() => reactiveColor.set("#ff6600")}
        />
        <Button
          testID="reactive"
          label={reactiveLabel()}
          size="sm"
          style={{ backgroundColor: reactiveColor() }}
        />
        <Button
          testID="open-modal"
          label="Open modal"
          size="sm"
          onPress={() => modalOpen.set(true)}
        />
      </View>
      <Modal
        open={modalOpen()}
        testID="modal"
        title="Modal title"
        description="Modal description"
        style={{ backgroundColor: "#098765" }}
        onClose={() => modalOpen.set(false)}
        actions={
          <Button
            testID="close-modal"
            label="Close"
            onPress={() => modalOpen.set(false)}
          />
        }
      >
        <Typography>Modal body</Typography>
      </Modal>
    </View>
  );
}

mount(() => (
  <Window id="main" title="Component fixture">
    {ComponentFixture}
  </Window>
));
