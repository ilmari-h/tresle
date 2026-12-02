import { createRoot } from "react-dom/client";
import { RunScreen } from "./ui/run-screen.tsx";

const [projectId, runId] = location.pathname.split("/").slice(-2).map(decodeURIComponent);
createRoot(document.getElementById("root")!).render(
  <RunScreen projectId={projectId!} runId={runId!} />,
);
