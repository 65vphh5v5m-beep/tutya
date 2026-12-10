
import { createClient } from "npm:@supabase/supabase-js@2";

Deno.serve(async (req) => {
  const json = (data: unknown, status = 200) =>
    new Response(JSON.stringify(data), {
      status,
      headers: {
        "Content-Type": "application/json"
      }
    });

  if (req.method !== "POST") {
    return json({ error: "Method not allowed" }, 405);
  }

  const secret = Deno.env.get("PUSH_WORKER_SECRET");

  if (
    !secret ||
    req.headers.get("x-worker-secret") !== secret
  ) {
    return json({ error: "Unauthorized" }, 401);
  }

  const supabase = createClient(
    Deno.env.get("SUPABASE_URL")!,
    Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!
  );

  const { data: queue, error } = await supabase
    .from("push_queue")
    .select("*")
    .eq("status", "pending")
    .lt("attempts", 5)
    .order("created_at", { ascending: true })
    .limit(10);

  if (error) {
    return json({ error: error.message }, 500);
  }

  let sent = 0;
  let failed = 0;
  let skipped = 0;

  for (const item of queue || []) {
    const attempts = item.attempts + 1;

    const { data: claimed, error: claimError } =
      await supabase
        .from("push_queue")
        .update({
          status: "processing",
          attempts
        })
        .eq("id", item.id)
        .eq("status", "pending")
        .eq("attempts", item.attempts)
        .select("id")
        .maybeSingle();

    if (claimError || !claimed) {
      skipped++;
      continue;
    }

    try {
      const { data: settings, error: settingsError } =
        await supabase
          .from("notification_settings")
          .select("enabled")
          .eq("user_id", item.user_id);

      if (settingsError) {
        throw new Error(settingsError.message);
      }

      if (settings?.some(s => s.enabled === false)) {
        const { error: updateError } = await supabase
          .from("push_queue")
          .update({
            status: "failed",
            last_error: "Notifications disabled"
          })
          .eq("id", item.id);

        if (updateError) {
          throw new Error(updateError.message);
        }

        skipped++;
        continue;
      }

      const { data: devices, error: deviceError } =
        await supabase
          .from("push_devices")
          .select("id, push_token")
          .eq("user_id", item.user_id)
          .eq("enabled", true);

      if (deviceError) {
        throw new Error(deviceError.message);
      }

      if (!devices?.length) {
        const { error: updateError } = await supabase
          .from("push_queue")
          .update({
            status: "failed",
            last_error: "No registered devices"
          })
          .eq("id", item.id);

        if (updateError) {
          throw new Error(updateError.message);
        }

        skipped++;
        continue;
      }

      let accepted = 0;

      for (const device of devices) {
        const response = await fetch(
          "https://exp.host/--/api/v2/push/send",
          {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              "Accept": "application/json"
            },
            body: JSON.stringify({
              to: device.push_token,
              sound: "default",
              title: "ТУТЯ",
              body: "У вас новое сообщение по QR-метке.",
              data: {
                message_id: item.message_id
              }
            }),
            signal: AbortSignal.timeout(10000)
          }
        );

        const result = await response.json();

        if (!response.ok) {
          throw new Error(
            "Expo HTTP " + response.status
          );
        }

        const ticket = result.data;

        if (ticket?.status === "ok") {
          accepted++;
        } else if (
          ticket?.details?.error ===
          "DeviceNotRegistered"
        ) {
          const { error: disableError } =
            await supabase
              .from("push_devices")
              .update({ enabled: false })
              .eq("id", device.id);

          if (disableError) {
            throw new Error(disableError.message);
          }
        } else {
          throw new Error(
            ticket?.message || "Push rejected"
          );
        }
      }

      if (!accepted) {
        throw new Error("No accepted notifications");
      }

      const { error: updateError } = await supabase
        .from("push_queue")
        .update({
          status: "sent",
          sent_at: new Date().toISOString(),
          last_error: null
        })
        .eq("id", item.id);

      if (updateError) {
        throw new Error(updateError.message);
      }

      sent++;

    } catch (e) {
      const { error: retryError } = await supabase
        .from("push_queue")
        .update({
          status: attempts >= 5
            ? "failed"
            : "pending",
          last_error: String(e).slice(0, 500)
        })
        .eq("id", item.id);

      if (retryError) {
        console.error(retryError.message);
      }

      failed++;
    }
  }

  return json({
    success: true,
    processed: queue?.length || 0,
    sent,
    failed,
    skipped
  });
});
