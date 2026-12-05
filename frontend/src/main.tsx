import { createRoot } from "react-dom/client";
import { Dashboard } from "./Dashboard";
import { McpAppTransport } from "./transport";
import "./style.css";
createRoot(document.getElementById("root")!).render(<Dashboard transport={new McpAppTransport()}/>);
