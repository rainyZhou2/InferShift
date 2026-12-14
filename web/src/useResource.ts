import { useState, useEffect, useCallback, useRef } from "react";
import { request } from "./api";

export function useResource<T>(path: string, interval = 0) {
  const [data, set] = useState<T>(),
    [error, fail] = useState("");
  const seq = useRef(0);
  const reload = useCallback(async () => {
    const n = ++seq.current;
    try {
      const result = await request<T>(path);
      if (n === seq.current) {
        set(result.data);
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
  return { data, error, reload };
}
