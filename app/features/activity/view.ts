import {
  type ActivityFilter,
  activityCount,
  activityFilterLabel,
  activityFilters,
  filteredActivity,
} from "@app/store/selectors";
import type { ActivityItem, AppState } from "@app/store/types";
import { pluralize } from "@app/utils/format";

/** One activity filter chip: its filter, label, count, and active state. */
export type ActivityFilterView = {
  /** The filter the chip selects. */
  filter: ActivityFilter;

  /** User-facing filter name. */
  label: string;

  /** Number of activity rows the filter would show. */
  count: number;

  /** Whether the page is showing this filter. */
  active: boolean;
};

/** Everything the Activity page renders from pure state. */
export type ActivityView = {
  /** The six filter chips in display order. */
  filters: readonly ActivityFilterView[];

  /** Rows matching the current filter, newest first. */
  rows: readonly ActivityItem[];

  /** Header copy for the filtered row count. */
  countLabel: string;

  /** Whether the filtered list is empty. */
  empty: boolean;
};

/** Derives the Activity page from pure state and the selected filter. */
export const activityView = (
  state: AppState,
  filter: ActivityFilter,
): ActivityView => {
  const rows = filteredActivity(state, filter);
  return {
    filters: activityFilters.map((candidate) => ({
      filter: candidate,
      label: activityFilterLabel(candidate),
      count: activityCount(state, candidate),
      active: candidate === filter,
    })),
    rows,
    countLabel: `${rows.length} ${pluralize(rows.length, "event", "events")}`,
    empty: rows.length === 0,
  };
};
