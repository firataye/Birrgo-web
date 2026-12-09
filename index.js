
const { onValueCreated } = require("firebase-functions/v2/database");
const { onSchedule } = require("firebase-functions/v2/scheduler");
const admin = require("firebase-admin");

admin.initializeApp();
const db = admin.database();

// Helper: Publish one post to all target Facebook Pages in parallel
async function publishToSelectedPages(postId, postData) {
  const postRef = db.ref(`scheduledPosts/${postId}`);

  // Atomically lock the post so cron & creation trigger never double-post
  const txn = await postRef.child("status").transaction((current) => {
    if (current === "pending") return "processing";
    return; // Abort if already processing or posted
  });

  if (!txn.committed) return;

  try {
    const pagesSnap = await db.ref("fbPages").once("value");
    const allPages = pagesSnap.val() || {};
    const targetKeys = postData.targetPages || [];

    const results = await Promise.all(
      targetKeys.map(async (pageKey) => {
        const page = allPages[pageKey];
        if (!page) {
          return { pageKey, ok: false, error: "Page not found in database" };
        }

        const params = new URLSearchParams({
          url: postData.imageUrl,
          caption: postData.caption || "",
          access_token: page.accessToken,
        });

        const res = await fetch(
          `https://graph.facebook.com/v25.0/${page.fbPageId}/photos`,
          { method: "POST", body: params }
        );
        const json = await res.json();

        return {
          pageKey,
          pageName: page.pageName,
          ok: res.ok,
          fbResponse: json,
        };
      })
    );

    const allSucceeded = results.every((r) => r.ok);
    await postRef.update({
      status: allSucceeded ? "posted" : "failed",
      postedAt: Date.now(),
      results,
    });
  } catch (err) {
    await postRef.update({
      status: "failed",
      error: err.message,
    });
  }
}

// 1. Immediate trigger when "Post Immediately" is chosen
exports.onPostCreated = onValueCreated("/scheduledPosts/{postId}", async (event) => {
  const postData = event.data.val();
  if (!postData || postData.status !== "pending") return;

  // If scheduledTime is now (or within 15 seconds), publish immediately
  if (postData.scheduledTime <= Date.now() + 15000) {
    await publishToSelectedPages(event.params.postId, postData);
  }
});

// 2. Scheduled worker (checks every 1 minute for due posts)
exports.processScheduledPosts = onSchedule("every 1 minutes", async () => {
  const now = Date.now();
  const snap = await db
    .ref("scheduledPosts")
    .orderByChild("status")
    .equalTo("pending")
    .once("value");

  const pendingPosts = snap.val();
  if (!pendingPosts) return;

  const dueJobs = Object.entries(pendingPosts)
    .filter(([, post]) => post.scheduledTime <= now)
    .map(([postId, post]) => publishToSelectedPages(postId, post));

  await Promise.all(dueJobs);
});

