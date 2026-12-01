import React from "react";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { Provider } from "react-redux";
import { MemoryRouter } from "react-router-dom";
import { listPendingTasks, ListTasksResponse } from "../api";
import store from "../store";
import PendingTasksTable from "./PendingTasksTable";

jest.mock("./SyntaxHighlighter", () => () => null);
jest.mock("../api", () => ({
  ...jest.requireActual("../api"),
  listPendingTasks: jest.fn(),
}));

function page(id: string, pending: number): ListTasksResponse {
  return {
    tasks: [{ id, queue: "test", type: "example", payload: "{}" } as ListTasksResponse["tasks"][number]],
    stats: { queue: "test", pending } as ListTasksResponse["stats"],
  };
}

test("ignores success and error from polls for the previous page", async () => {
  jest.useFakeTimers();
  try {
    let finishPoll!: (response: ListTasksResponse) => void;
    let failPoll!: (error: Error) => void;
    const list = listPendingTasks as jest.MockedFunction<typeof listPendingTasks>;
    list
      .mockResolvedValueOnce(page("00000001-task", 50))
      .mockReturnValueOnce(new Promise((resolve) => { finishPoll = resolve; }))
      .mockReturnValueOnce(new Promise((_, reject) => { failPoll = reject; }))
      .mockResolvedValueOnce(page("00000021-task", 51));

    render(
      <Provider store={store}>
        <MemoryRouter>
          <PendingTasksTable queue="test" totalTaskCount={50} />
        </MemoryRouter>
      </Provider>
    );
    await act(async () => {});
    expect(screen.getByText("00000001")).toBeInTheDocument();

    const { pollInterval, taskRowsPerPage } = store.getState().settings;
    act(() => { jest.advanceTimersByTime(2 * pollInterval * 1000); });
    expect(list.mock.calls.map(([, options]) => options?.page)).toEqual([1, 1, 1]);

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "next page" }));
    });
    expect(list).toHaveBeenLastCalledWith("test", { page: 2, size: taskRowsPerPage });
    expect(screen.getByText("00000021")).toBeInTheDocument();

    await act(async () => { finishPoll(page("00000001-task", 50)); });
    expect(screen.getByText("00000021")).toBeInTheDocument();
    expect(store.getState().queues.data[0].currentStats.pending).toBe(51);

    await act(async () => { failPoll(new Error("previous page failed")); });
    expect(screen.getByText("00000021")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
  } finally {
    jest.useRealTimers();
  }
});
