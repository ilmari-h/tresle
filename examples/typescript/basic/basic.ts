import { task, workflow } from "@tresle/tasks";
import { z } from "zod";

const order = z.object({
  orderId: z.string(),
  customerEmail: z.string().email(),
  items: z.array(z.object({ sku: z.string(), quantity: z.number().int().positive() })),
});

const reservedOrder = order.extend({ reservationId: z.string() });

async function mockApiCall<T>(service: string, request: string, response: T): Promise<T> {
  console.log(`[mock ${service}] ${request}`);
  await Bun.sleep(300);
  return response;
}

const commerceApi = {
  getOrder: (orderId: string) =>
    mockApiCall("commerce", `GET /orders/${orderId}`, {
      orderId,
      customerEmail: "ada@example.com",
      items: [
        { sku: "desk-lamp", quantity: 1 },
        { sku: "coffee-beans", quantity: 2 },
      ],
    }),
};

const warehouseApi = {
  reserve: (orderId: string, items: z.infer<typeof order>["items"]) =>
    mockApiCall("warehouse", `POST /reservations (${items.length} items)`, {
      reservationId: `reservation-${orderId}`,
    }),
};

const emailApi = {
  sendConfirmation: (email: string, orderId: string) =>
    mockApiCall("email", `POST /messages to ${email}`, {
      messageId: `confirmation-${orderId}`,
    }),
};

export const fetchOrder = task({
  id: "fetch-order",
  version: 1,
  input: z.object({ orderId: z.string() }),
  run: async ({ orderId }, ctx) => {
    ctx.info(`fetching order ${orderId}`);
    return commerceApi.getOrder(orderId);
  },
});

export const reserveInventory = task({
  id: "reserve-inventory",
  version: 1,
  input: order,
  run: async (input, ctx) => {
    ctx.info(`reserving ${input.items.length} items`);
    const reservation = await warehouseApi.reserve(input.orderId, input.items);
    return { ...input, ...reservation };
  },
});

export const sendConfirmation = task({
  id: "send-confirmation",
  version: 1,
  input: reservedOrder,
  run: async (input, ctx) => {
    ctx.info(`emailing ${input.customerEmail}`);
    const message = await emailApi.sendConfirmation(input.customerEmail, input.orderId);
    return { orderId: input.orderId, reservationId: input.reservationId, ...message };
  },
});

export const fulfillOrder = workflow({
  id: "fulfill-order",
  run: fetchOrder.then(reserveInventory).then(sendConfirmation),
});
