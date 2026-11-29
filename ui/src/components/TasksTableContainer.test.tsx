import { fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Provider } from "react-redux";
import { MemoryRouter } from "react-router-dom";
import { ListTasksResponse, TaskInfo, listPendingTasks } from "../api";
import store from "../store";
import TasksTableContainer from "./TasksTableContainer";

jest.mock("../api", () => ({
  ...jest.requireActual("../api"),
  listPendingTasks: jest.fn(),
}));

jest.mock("./SyntaxHighlighter", () => () => null);

test("applies a header filter, shows the matching count, and clears it", async () => {
  const queue = "test-queue";
  const stats = { queue, pending: 25 };
  const match = { id: "matching-task", type: "resize-image", queue };
  const other = { id: "other-task", type: "send-notification", queue };
  const response = (
    tasks: Pick<TaskInfo, "id" | "queue" | "type">[],
    matchCount?: number
  ) => ({ tasks, stats, match_count: matchCount } as ListTasksResponse);
  const list = listPendingTasks as jest.MockedFunction<typeof listPendingTasks>;
  list
    .mockResolvedValueOnce(response([match, other]))
    .mockResolvedValueOnce(response([match], 1))
    .mockResolvedValueOnce(response([], 0))
    .mockResolvedValueOnce(response([match, other]));

  render(
    <Provider store={store}>
      <MemoryRouter>
        <TasksTableContainer queue={queue} selected="pending" />
      </MemoryRouter>
    </Provider>
  );

  expect(await screen.findByText("send-notification")).toBeVisible();
  const name = screen.getByRole("textbox", { name: "Header name" });
  const value = screen.getByRole("textbox", { name: "Header value (optional)" });
  const apply = screen.getByRole("button", { name: "Filter by header" });

  fireEvent.change(name, { target: { value: "fixture" } });
  fireEvent.change(value, { target: { value: "example" } });
  userEvent.click(apply);

  expect(await screen.findByText("1-1 of 1")).toBeVisible();
  expect(screen.getByText("resize-image")).toBeVisible();
  expect(screen.queryByText("send-notification")).not.toBeInTheDocument();
  expect(list).toHaveBeenLastCalledWith(
    queue,
    expect.objectContaining({
      page: 1,
      headerFilter: { name: "fixture", value: "example" },
    })
  );

  fireEvent.change(value, { target: { value: "" } });
  userEvent.click(apply);
  expect(
    await screen.findByText("No tasks match the header filter.")
  ).toBeVisible();
  expect(list).toHaveBeenLastCalledWith(
    queue,
    expect.objectContaining({ headerFilter: { name: "fixture" } })
  );

  userEvent.click(screen.getByRole("button", { name: "Clear" }));
  expect(await screen.findByText("send-notification")).toBeVisible();
  expect(name).toHaveValue("");
  expect(value).toHaveValue("");
  expect(list).toHaveBeenLastCalledWith(
    queue,
    expect.objectContaining({ page: 1, headerFilter: undefined })
  );
});
