import { useEffect, useMemo } from "react";
import { useSelector } from "react-redux";
import { useLocation } from "react-router-dom";
import { AppState } from "../store";

// usePolling runs doFn immediately and then every interval seconds.
// The signal marks results invalid when the polling effect is replaced.
export function usePolling(doFn: (signal: AbortSignal) => void, interval: number) {
  const selectedConnection = useSelector(
    (state: AppState) => state.connections.selected
  );

  useEffect(() => {
    const controller = new AbortController();
    const run = () => doFn(controller.signal);
    run();
    const id = setInterval(run, interval * 1000);
    return () => {
      clearInterval(id);
      controller.abort();
    };
  }, [interval, doFn, selectedConnection]);
}

// useQuery gets the URL search params from the current URL.
export function useQuery(): URLSearchParams {
  const { search } = useLocation();
  return useMemo(() => new URLSearchParams(search), [search]);
}
