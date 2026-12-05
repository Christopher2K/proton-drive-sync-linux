import { startingEvent, updateEvent } from "@app/features/engine/test-events";
import { expect, test } from "nsh/test";
import { dispatch, getState, select } from "./store";

test("dispatch updates only the slices that changed", () => {
  const before = getState();
  expect(before.session.phase).toBe("starting");

  dispatch({ type: "engine-event", event: startingEvent(1, 1) });
  const started = getState();
  expect(started.engine.generation).toBe(1);
  expect(started.session).toBe(before.session);

  dispatch({ type: "navigate", page: "settings" });
  const navigated = getState();
  expect(select((state) => state.session.page)).toBe("settings");
  expect(navigated.engine).toBe(started.engine);
  expect(navigated.activity).toBe(started.activity);
  expect(navigated.inbox).toBe(started.inbox);
  expect(navigated.preferences).toBe(started.preferences);

  dispatch({
    type: "engine-event",
    event: updateEvent(2, "Activity", {
      kind: "Uploaded",
      path: "a.txt",
      atUnix: 5,
    }),
  });
  const activity = getState();
  expect(activity.activity.length).toBe(1);
  expect(activity.activity[0]?.path).toBe("a.txt");
  expect(activity.session).toBe(navigated.session);
});
