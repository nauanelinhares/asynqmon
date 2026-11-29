import { useEffect, useState } from "react";
import axios from "axios";
import Button from "@material-ui/core/Button";
import Chip from "@material-ui/core/Chip";
import Popover from "@material-ui/core/Popover";
import TextField from "@material-ui/core/TextField";
import Typography from "@material-ui/core/Typography";
import { makeStyles } from "@material-ui/core/styles";
import FilterListIcon from "@material-ui/icons/FilterList";
import Autocomplete from "@material-ui/lab/Autocomplete";
import { HeaderFilter, TaskHeaderOptions, listTaskHeaderOptions } from "../api";
import { TaskState } from "../types/taskState";

const useStyles = makeStyles((theme) => ({
  panel: {
    display: "grid",
    gap: theme.spacing(1.5),
    width: "min(300px, calc(100vw - 64px))",
    padding: theme.spacing(2),
  },
  clear: {
    justifySelf: "start",
  },
  option: {
    overflowWrap: "anywhere",
  },
  chip: {
    maxWidth: 184,
  },
}));

interface Scope {
  queue: string;
  state: TaskState;
  group?: string;
}

interface Option {
  value?: string;
}

const anyValue: Option = {};
const emptyOptions: TaskHeaderOptions = { options: [], limited: false };

function optionLabel(value: string, emptyLabel: string) {
  if (value.length > 100) {
    return value.slice(0, 100) + "…";
  }
  return value || emptyLabel;
}

interface DropdownProps extends Scope {
  kind: "name" | "value";
  name?: string;
  selected?: string;
  onChange: (value?: string) => void;
}

function HeaderDropdown({ queue, state, group, kind, name, selected, onChange }: DropdownProps) {
  const classes = useStyles();
  const isValue = kind === "value";
  const disabled = isValue && name === undefined;
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [result, setResult] = useState(emptyOptions);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(false);

  useEffect(() => {
    if (!open || disabled) {
      return;
    }

    const { token, cancel } = axios.CancelToken.source();
    setResult(emptyOptions);
    setLoading(true);
    setError(false);
    const timer = setTimeout(async () => {
      try {
        const response = await listTaskHeaderOptions(queue, state, group, name, query, token);
        if (!token.reason) {
          setResult(response);
        }
      } catch {
        if (!token.reason) {
          setError(true);
        }
      } finally {
        if (!token.reason) {
          setLoading(false);
        }
      }
    }, query ? 250 : 0);
    return () => {
      clearTimeout(timer);
      cancel();
    };
  }, [open, disabled, queue, state, group, name, query]);

  const options: Option[] = (open ? result.options : []).map((value) => ({ value }));
  if (isValue) {
    options.unshift(anyValue);
  }
  if (selected !== undefined && !options.some((option) => option.value === selected)) {
    options.push({ value: selected });
  }
  const label = isValue ? "Header value" : "Header name";
  return (
    <>
      <Autocomplete
        id={"task-header-" + kind}
        disabled={disabled}
        size="small"
        open={open}
        onOpen={() => {
          setResult(emptyOptions);
          setLoading(true);
          setOpen(true);
        }}
        onClose={() => {
          setOpen(false);
          setQuery("");
        }}
        options={options}
        filterOptions={(items) => items}
        value={selected === undefined ? (isValue ? anyValue : null) : { value: selected }}
        getOptionSelected={(option, current) => option.value === current.value}
        getOptionLabel={({ value }) =>
          value === undefined ? "Any value" : optionLabel(value, isValue ? "(empty value)" : "(empty name)")
        }
        onInputChange={(_, input, reason) => {
          if (reason === "input") {
            setQuery(input);
          }
        }}
        onChange={(_, option) => onChange(option?.value)}
        loading={loading}
        noOptionsText={error ? "Could not load options" : "No matching headers"}
        renderInput={(params) => <TextField {...params} variant="outlined" label={label} />}
        classes={{ option: classes.option }}
      />
      {open && (
        <Typography variant="caption" color={error ? "error" : "textSecondary"} aria-live="polite">
          {error
            ? "Could not load options. Reopen the dropdown to retry."
            : loading
            ? "Loading options…"
            : result.limited
            ? "Some options are hidden. Type to narrow the results."
            : null}
        </Typography>
      )}
    </>
  );
}

interface Props extends Scope {
  value?: HeaderFilter;
  onChange: (filter?: HeaderFilter) => void;
}

export default function TaskHeaderFilter({ value, onChange, ...scope }: Props) {
  const classes = useStyles();
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  const disabled = scope.state === "aggregating" && scope.group === undefined;
  return (
    <>
      <Chip
        className={classes.chip}
        clickable
        variant="outlined"
        color={value ? "primary" : "default"}
        icon={<FilterListIcon />}
        label={value ? "Headers · " + optionLabel(value.name, "(empty name)") : "Headers"}
        disabled={disabled}
        aria-expanded={Boolean(anchor)}
        aria-haspopup="dialog"
        onClick={(event) => setAnchor(event.currentTarget)}
      />
      <Popover
        anchorEl={anchor}
        open={Boolean(anchor)}
        onClose={() => setAnchor(null)}
        anchorOrigin={{ vertical: "bottom", horizontal: "left" }}
        PaperProps={{ role: "dialog", "aria-label": "Filter by task headers" }}
      >
        <div className={classes.panel}>
          <HeaderDropdown
            {...scope}
            kind="name"
            selected={value?.name}
            onChange={(name) => onChange(name === undefined ? undefined : { name })}
          />
          <HeaderDropdown
            key={JSON.stringify(value?.name)}
            {...scope}
            kind="value"
            name={value?.name}
            selected={value?.value}
            onChange={(selected) => value && onChange({ name: value.name, value: selected })}
          />
          <Button size="small" className={classes.clear} disabled={!value} onClick={() => onChange()}>
            Clear filter
          </Button>
        </div>
      </Popover>
    </>
  );
}
