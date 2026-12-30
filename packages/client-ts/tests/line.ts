/** A way to a real server that can fail. */
import { createServer, connect as dialUp, type Socket } from "node:net";

/** How a {@link Line} is: `hung` takes connections and nothing comes of them;
 * `mute` passes on what is asked and not what is answered; `cut` closes every
 * one at once. */
type State = "up" | "hung" | "mute" | "cut";

/** Where the answer to AUTH says whether the server has a log. */
const HAS_LOG_AT = 13;

/** The first answer of a server, with it saying that it has an invalidation log:
 * a real one with a log takes a broker, too. */
function logged(answer: Buffer): Buffer {
  const text = answer.toString("latin1");
  if (text.startsWith("HTTP/"))
    return Buffer.from(text.replace("; log=0", "; log=1"), "latin1");
  answer[HAS_LOG_AT] = 1;
  return answer;
}

export class Line {
  /** How many answers were not passed on. */
  kept = 0;
  private state: State = "up";
  private readonly sockets = new Set<Socket>();
  private readonly listener;

  constructor(
    private readonly to: number,
    /** Whether the server is to seem to have an invalidation log. */
    private readonly hasLog = false,
  ) {
    this.listener = createServer((client) => {
      this.sockets.add(client);
      client.on("error", () => undefined);
      client.on("close", () => this.sockets.delete(client));
      if (this.state === "cut") client.destroy();
      if (this.state === "cut" || this.state === "hung") return;
      const server = dialUp(this.to, "127.0.0.1");
      this.sockets.add(server);
      server.on("error", () => undefined);
      server.on("close", () => {
        this.sockets.delete(server);
        client.destroy();
      });
      client.on("close", () => server.destroy());
      client.on("data", (d) => this.state !== "hung" && server.write(d));
      let isFirst = true;
      server.on("data", (d: Buffer) => {
        // One connection may have many answers of HTTP.
        const isHead = isFirst || d.subarray(0, 5).toString() === "HTTP/";
        isFirst = false;
        if (this.state !== "up") {
          this.kept++;
          return;
        }
        client.write(this.hasLog && isHead ? logged(d) : d);
      });
    });
  }

  async listen(port = 0): Promise<number> {
    await new Promise<void>((done) =>
      this.listener.listen(port, "127.0.0.1", done),
    );
    return (this.listener.address() as { port: number }).port;
  }

  set(state: State): void {
    // What hung does not go on later.
    if (this.state === "hung" || state === "cut")
      for (const s of this.sockets) s.destroy();
    this.state = state;
  }

  close(): void {
    this.set("cut");
    this.listener.close();
  }
}
