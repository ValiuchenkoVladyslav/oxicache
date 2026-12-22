import { type Client, cluster, type Transport } from "../src/index";

/** A client of the one server behind `transport`, for tests that look at the
 * transport as well. */
export async function over(
  transport: Transport | Promise<Transport>,
): Promise<Client> {
  const t = await transport;
  return cluster({
    servers: [{ name: "a", addr: "a:1" }],
    open: () => t,
  });
}
