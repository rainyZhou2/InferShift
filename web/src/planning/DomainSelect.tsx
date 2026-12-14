import { useState } from "react";
import { PagedList } from "../PagedList";

export function DomainSelect({
  rows,
  initial,
  name,
  current,
  choose,
}: {
  rows: string[];
  initial?: string | string[];
  name?: string;
  current?: string;
  choose?: (value: string) => void;
}) {
  const multiple = Array.isArray(initial);
  const [selected, set] = useState(() =>
    multiple ? initial : [initial ?? rows[0]],
  );
  const values = current ? [current] : selected;
  const label = choose ? "依赖节点" : "故障域";
  return (
    <div className="domainSelect">
      <PagedList
        label={label}
        rows={rows}
        size={50}
        search={(id, q) => id.includes(q)}
      >
        {(page) => (
          <label>
            {!choose && (multiple ? "故障域（支持多选）" : label)}
            <select
              name={name}
              aria-label={choose ? "选择资源" : undefined}
              multiple={multiple}
              required
              value={multiple ? values : values[0]}
              onChange={(e) => {
                if (choose) choose(e.target.value);
                else
                  set(
                    Array.from(
                      e.target.selectedOptions,
                      (option) => option.value,
                    ),
                  );
              }}
            >
              {values
                .filter((id) => !page.includes(id))
                .map((id) => (
                  <option value={id} key={id}>
                    已选 · {id}
                  </option>
                ))}
              {page.map((id) => (
                <option key={id}>{id}</option>
              ))}
            </select>
          </label>
        )}
      </PagedList>
    </div>
  );
}
