import { useState, useEffect, useCallback, useRef } from "react";
import { request } from "./api";

export function useResource<T>(path: string, interval = 0) {
  const [response, set] = useState<{
      data: T;
      startedAt: number;
      wallTime: number;
    }>(),
    [error, fail] = useState("");
  const seq = useRef(0);
  const reload = useCallback(async () => {
    const n = ++seq.current;
    const startedAt = performance.now(),
      wallTime = Date.now();
    try {
      const result = await request<T>(path);
      if (n === seq.current) {
        set({ data: result.data, startedAt, wallTime });
        fail("");
      }
    } catch (e) {
      if (n === seq.current) fail(e instanceof Error ? e.message : String(e));
    }
  }, [path]);
  useEffect(() => {
    set(undefined);
    let stop = false,
      timer = 0;
    async function run() {
      await reload();
      if (!stop && interval) timer = window.setTimeout(run, interval);
    }
    run();
    return () => {
      stop = true;
      seq.current++;
      clearTimeout(timer);
    };
  }, [reload, interval]);
  return {
    data: response?.data,
    error,
    reload,
    elapsedMS: () =>
      response
        ? Math.max(
            0,
            performance.now() - response.startedAt,
            Date.now() - response.wallTime,
          )
        : Infinity,
  };
}
