import { createRoot } from "react-dom/client";
import { RunScreen } from "./ui/run-screen.tsx";

const runId = decodeURIComponent(location.pathname.split("/").at(-1)!);
createRoot(document.getElementById("root")!).render(<RunScreen runId={runId} />);
