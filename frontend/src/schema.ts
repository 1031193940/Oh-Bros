import { z } from "zod";
// Configure Zod before the MCP SDK constructs its protocol schemas inside the host CSP.
z.config({jitless:true});
export { z };
