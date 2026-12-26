import { Button, Card, Typography } from "@heroui/react";
import { useQuery } from "@tanstack/react-query";
import { toast } from "sonner";
import { $api } from "@/api/client";
import { userMessage } from "@/api/errors";
import { currentUserQueryOptions } from "@/auth/queries";
import { LinkButton } from "@/components/link-button";
import { isActiveStatus, TaskStatusChip } from "@/components/task-status-chip";
import { useDateTimeFormatter } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";

export function LibraryCheckCard() {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const { data: user } = useQuery(currentUserQueryOptions());
  const checks = $api.useQuery(
    "get",
    "/v1/jobs",
    { params: { query: { type: "library_check", limit: 50 } } },
    {
      // An administrator gets the checks of all users.
      select: (page) => page.tasks.find((task) => task.args?.user_id === user?.userId),
      refetchOnMount: "always",
      refetchInterval: (query) =>
        query.state.data?.tasks.some((task) => isActiveStatus(task.status)) ? 5_000 : false,
    },
  );
  const start = $api.useMutation("post", "/v1/storage/check", {
    onError: (error) => toast.error(t("storage.check.failed"), { description: userMessage(error) }),
    onSettled: () => checks.refetch(),
  });
  const last = checks.data;
  return (
    <Card className="gap-4 p-5">
      <div>
        <Typography type="h2" className="text-base font-semibold">
          {t("storage.check.title")}
        </Typography>
        <Typography.Paragraph className="text-sm text-muted">
          {t("storage.check.desc")}
        </Typography.Paragraph>
      </div>
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2 text-xs text-muted" aria-live="polite">
          {last ? (
            <>
              <TaskStatusChip status={last.status} />
              <span>
                {t("storage.check.last", {
                  date: formatDateTime.format(new Date(last.completedAt ?? last.createdAt)),
                })}
              </span>
            </>
          ) : null}
        </div>
        <div className="flex flex-wrap gap-2">
          {last ? (
            <LinkButton to="/tasks/$id" params={{ id: last.id }} size="sm" variant="tertiary">
              {t("problems.open.task")}
            </LinkButton>
          ) : null}
          <Button
            size="sm"
            variant="primary"
            isPending={start.isPending}
            isDisabled={!!last && isActiveStatus(last.status)}
            onPress={() => start.mutate({})}
          >
            {t("storage.check.start")}
          </Button>
        </div>
      </div>
    </Card>
  );
}
