import { MouseEvent } from "react";
import TableCell from "@material-ui/core/TableCell";
import Link from "@material-ui/core/Link";
import { Link as RouterLink } from "react-router-dom";
import Typography from "@material-ui/core/Typography";
import { makeStyles } from "@material-ui/core/styles";
import { TaskInfo } from "../api";
import { taskDetailsPath } from "../paths";

const useStyles = makeStyles((theme) => ({
  link: {
    display: "inline-block",
  },
  preview: {
    display: "flex",
    gap: theme.spacing(0.5),
    maxWidth: "clamp(9rem, 18vw, 16rem)",
    alignItems: "baseline",
    fontFamily: "monospace",
  },
  part: {
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
  },
  name: {
    flexShrink: 0,
    maxWidth: "55%",
    fontWeight: theme.typography.fontWeightMedium,
  },
}));

export default function TaskHeadersCell({ task }: { task: TaskInfo }) {
  const classes = useStyles();
  const summary = task.header_summary;
  return (
    <TableCell>
      {summary?.entries.length ? (
        <Link
          component={RouterLink}
          to={taskDetailsPath(task.queue, task.id)}
          onClick={(event: MouseEvent<HTMLAnchorElement>) => event.stopPropagation()}
          className={classes.link}
          color="inherit"
          aria-label={"View full headers for task " + task.id}
        >
          {summary.entries.map(({ name, value }, index) => (
            <Typography component="div" variant="caption" className={classes.preview} key={index}>
              <span className={classes.part + " " + classes.name}>{name || "(empty name)"}</span>
              <span className={classes.part}>{value || "(empty value)"}</span>
            </Typography>
          ))}
          {summary.count > summary.entries.length && (
            <Typography component="div" variant="caption" color="textSecondary">
              +{summary.count - summary.entries.length} more
            </Typography>
          )}
        </Link>
      ) : (
        <Typography variant="caption" color="textSecondary">No headers</Typography>
      )}
    </TableCell>
  );
}
