import { tr, locale } from "./i18n";
import { ReactNode, useState } from "react";
import { fmt } from "./api";

export function PagedList<T>({
  rows,
  label,
  search,
  children,
  size = 25,
  always = false,
}: {
  rows: T[];
  label: string;
  search?: (row: T, query: string) => boolean;
  children: (page: T[]) => ReactNode;
  size?: number;
  always?: boolean;
}) {
  const [filter, setFilter] = useState(""),
    [index, select] = useState(0);
  const query = filter.trim().toLowerCase();
  const matches =
    search && query ? rows.filter((row) => search(row, query)) : rows;
  const last = Math.max(0, Math.ceil(matches.length / size) - 1);
  const page = Math.min(index, last),
    start = page * size;
  return (
    <>
      {(always || rows.length > size || filter) && (
        <div className="listPages" role="group" aria-label={label + tr("分页")}>
          {search && (
            <input
              type="search"
              aria-label={tr("筛选") + label}
              placeholder={tr("筛选") + label}
              value={filter}
              onChange={(e) => {
                setFilter(e.target.value);
                select(0);
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter") e.preventDefault();
              }}
            />
          )}
          <span aria-live="polite">
            {matches.length
              ? fmt(start + 1) +
                "–" +
                fmt(Math.min(start + size, matches.length))
              : "0"}{" "}
            / {fmt(matches.length)}
          </span>
          {last > 0 && (
            <>
              {(
                [
                  [tr("首页"), 0],
                  [tr("上一页"), page - 1],
                  [tr("下一页"), page + 1],
                  [tr("末页"), last],
                ] as const
              ).map(([name, target]) => (
                <button
                  key={name}
                  aria-label={label + (locale === "en" ? " " : "") + name}
                  type="button"
                  disabled={target < 0 || target > last || target === page}
                  onClick={() => select(target)}
                >
                  {name}
                </button>
              ))}
            </>
          )}
        </div>
      )}
      {children(matches.slice(start, start + size))}
    </>
  );
}
