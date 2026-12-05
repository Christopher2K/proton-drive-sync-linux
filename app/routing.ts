import { dispatch, select } from "@app/store/store";
import type { ShellPage } from "@app/store/types";

/** The shell pages are the store's `ShellPage` values. */
export type PageId = ShellPage;

/** The page currently shown in the shell. */
export const activePage = (): PageId => select((state) => state.session.page);

/** Switches the shell to `page`; the reducer owns navigation policy. */
export const navigate = (page: PageId): void => {
  dispatch({ type: "navigate", page });
};
