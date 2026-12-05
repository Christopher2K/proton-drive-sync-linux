import type { AppAction, Dispatch } from "@app/store/types";
import { expect, test } from "nsh/test";
import { mountEngineEffects } from "./effects";
import { createFakeEngineBridge } from "./fake-bridge";
import { updateEvent } from "./test-events";

const recorder = () => {
  const actions: AppAction[] = [];
  const dispatch: Dispatch = (action) => {
    actions.push(action);
  };
  return { actions, dispatch };
};

test("subscribes before starting the engine", () => {
  const bridge = createFakeEngineBridge();
  const { actions, dispatch } = recorder();
  const mounted = mountEngineEffects(bridge, dispatch, {
    root: "/tmp/root",
    socket: "/tmp/sock",
  });

  expect(bridge.calls).toEqual(["on", "start"]);
  expect(bridge.starts).toBe(1);
  expect(mounted.start.generation).toBe(1);
  expect(actions).toContainEqual({
    type: "preferences/root",
    root: "/tmp/fake-root",
  });
});

test("dispatches checked events until disposed", () => {
  const bridge = createFakeEngineBridge();
  const { actions, dispatch } = recorder();
  const mounted = mountEngineEffects(bridge, dispatch);

  bridge.emit(updateEvent(1, "Activity", { kind: "Uploaded", path: "a.txt" }));
  expect(actions).toContainEqual({
    type: "engine-event",
    event: updateEvent(1, "Activity", { kind: "Uploaded", path: "a.txt" }),
  });

  mounted.dispose();
  expect(bridge.calls).toContain("off");
  expect(bridge.listeners).toBe(0);

  bridge.emit(updateEvent(2, "Activity", { kind: "Uploaded", path: "b.txt" }));
  expect(actions.length).toBe(2);
});

test("disposing twice unsubscribes once", () => {
  const bridge = createFakeEngineBridge();
  const { dispatch } = recorder();
  const mounted = mountEngineEffects(bridge, dispatch);

  mounted.dispose();
  mounted.dispose();
  expect(bridge.calls.filter((call) => call === "off").length).toBe(1);
});

test("unsubscribes when starting throws", () => {
  const bridge = createFakeEngineBridge();
  const { dispatch } = recorder();
  bridge.start = () => {
    bridge.calls.push("start");
    throw new Error("no engine");
  };

  expect(() => mountEngineEffects(bridge, dispatch)).toThrow("no engine");
  expect(bridge.listeners).toBe(0);
  expect(bridge.calls).toEqual(["on", "start", "off"]);
});
