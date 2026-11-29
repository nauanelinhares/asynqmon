import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Provider } from "react-redux";
import { MemoryRouter } from "react-router-dom";
import {
  ListTasksResponse,
  TaskHeaderOptions,
  TaskInfo,
  listPendingTasks,
  listScheduledTasks,
  listTaskHeaderOptions,
} from "../api";
import store from "../store";
import TasksTableContainer from "./TasksTableContainer";

jest.mock("../api", () => ({
  ...jest.requireActual("../api"),
  listPendingTasks: jest.fn(),
  listScheduledTasks: jest.fn(),
  listTaskHeaderOptions: jest.fn(),
}));

jest.mock("./SyntaxHighlighter", () => () => null);

const queue = "test-queue";
const stats = { queue, pending: 25, scheduled: 1 };
const match = {
  id: "matching-task",
  type: "resize-image",
  queue,
  header_summary: {
    entries: [{ name: "source", value: "import" }],
    count: 2,
  },
};
const other = { id: "other-task", type: "send-notification", queue };
const response = (
  tasks: Pick<TaskInfo, "id" | "queue" | "type" | "header_summary">[],
  matchCount?: number
) => ({ tasks, stats, match_count: matchCount } as ListTasksResponse);

function table(state: "pending" | "scheduled") {
  return (
    <Provider store={store}>
      <MemoryRouter>
        <TasksTableContainer queue={queue} selected={state} />
      </MemoryRouter>
    </Provider>
  );
}

const list = listPendingTasks as jest.MockedFunction<typeof listPendingTasks>;
const facets = listTaskHeaderOptions as jest.MockedFunction<typeof listTaskHeaderOptions>;

beforeEach(() => {
  window.ROOT_PATH = "";
  list.mockReset();
  facets.mockReset();
});

function openDropdown(label: string) {
  fireEvent.keyDown(screen.getByLabelText(label), { key: "ArrowDown" });
}

test("shows bounded header previews and loads scoped dropdowns on demand", async () => {
  list.mockImplementation(async (_, options) => {
    if (options?.headerFilter?.value === "") {
      return response([], 0);
    }
    if (options?.headerFilter?.value === "import") {
      return response([match], 1);
    }
    if (options?.headerFilter) {
      return response([match, other], 2);
    }
    return response([match, other]);
  });
  facets.mockImplementation(async (_queue, _state, _group, name) => ({
    options: name === undefined ? ["source"] : ["", "import"],
    limited: false,
  }));

  render(table("pending"));
  expect(await screen.findByText("send-notification")).toBeVisible();
  expect(screen.getByText("No headers")).toBeVisible();
  expect(screen.getByText("+1 more")).toBeVisible();
  expect(screen.getByRole("link", { name: "View full headers for task matching-task" }))
    .toHaveAttribute("href", "/queues/test-queue/tasks/matching-task");
  expect(facets).not.toHaveBeenCalled();

  userEvent.click(screen.getByRole("button", { name: "Headers" }));
  expect(facets).not.toHaveBeenCalled();
  openDropdown("Header name");
  userEvent.click(await screen.findByRole("option", { name: "source" }));
  expect(await screen.findByText("1-2 of 2")).toBeVisible();
  expect(facets).toHaveBeenCalledWith(queue, "pending", undefined, undefined, "", expect.anything());

  openDropdown("Header value");
  expect(await screen.findByRole("option", { name: "(empty value)" })).toBeVisible();
  userEvent.click(screen.getByRole("option", { name: "import" }));
  expect(await screen.findByText("1-1 of 1")).toBeVisible();
  expect(screen.queryByText("send-notification")).not.toBeInTheDocument();
  expect(facets).toHaveBeenLastCalledWith(queue, "pending", undefined, "source", "", expect.anything());
  expect(list).toHaveBeenLastCalledWith(queue, expect.objectContaining({
    page: 1,
    headerFilter: { name: "source", value: "import" },
  }));

  openDropdown("Header value");
  userEvent.click(await screen.findByRole("option", { name: "(empty value)" }));
  expect(await screen.findByText("No tasks match the header filter.")).toBeVisible();
  expect(list).toHaveBeenLastCalledWith(queue, expect.objectContaining({
    headerFilter: { name: "source", value: "" },
  }));

  openDropdown("Header value");
  userEvent.click(await screen.findByRole("option", { name: "Any value" }));
  expect(await screen.findByText("1-2 of 2")).toBeVisible();

  userEvent.click(screen.getByRole("button", { name: "Clear filter" }));
  expect(await screen.findByText("send-notification")).toBeVisible();
  expect(list).toHaveBeenLastCalledWith(queue, expect.objectContaining({
    page: 1,
    headerFilter: undefined,
  }));
}, 15000);

test("discards a delayed options response when the task state changes", async () => {
  list.mockResolvedValue(response([match]));
  (listScheduledTasks as jest.Mock).mockResolvedValue(response([other]));
  let resolvePending!: (options: TaskHeaderOptions) => void;
  facets.mockImplementation(async (_, state) =>
    state === "pending"
      ? new Promise<TaskHeaderOptions>((resolve) => { resolvePending = resolve; })
      : { options: ["schedule-only"], limited: false }
  );

  const { rerender } = render(table("pending"));
  await screen.findByText("resize-image");
  userEvent.click(screen.getByRole("button", { name: "Headers" }));
  openDropdown("Header name");
  await waitFor(() => expect(facets).toHaveBeenCalledTimes(1));

  rerender(table("scheduled"));
  await screen.findByText("send-notification");
  userEvent.click(screen.getByRole("button", { name: "Headers" }));
  openDropdown("Header name");
  expect(await screen.findByRole("option", { name: "schedule-only" })).toBeVisible();

  await act(async () => resolvePending({ options: ["old-pending"], limited: false }));
  expect(screen.queryByRole("option", { name: "old-pending" })).not.toBeInTheDocument();
});
