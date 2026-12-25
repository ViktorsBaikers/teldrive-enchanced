import { useLocation, useNavigate, useRouter } from "@tanstack/react-router";
import { useEffect, useRef } from "react";

declare module "@tanstack/react-router" {
  interface HistoryState {
    overlay?: boolean;
  }
}

/**
 * Gives an open overlay an entry of its own in the browser history, with the same address, so that
 * Back closes the overlay and stays on the page.
 */
export function useBackCloses(isOpen: boolean, close: () => void) {
  const navigate = useNavigate();
  const { history } = useRouter();
  const onEntry = useLocation({ select: (location) => location.state.overlay === true });
  const previous = useRef({ isOpen: false, onEntry: false });
  useEffect(() => {
    const before = previous.current;
    previous.current = { isOpen, onEntry };
    if (isOpen && !onEntry) {
      if (before.onEntry) close();
      else if (!before.isOpen)
        void navigate({
          to: ".",
          search: true,
          hash: true,
          state: (state) => ({ ...state, overlay: true }),
          resetScroll: false,
        });
    } else if (!isOpen && onEntry && (before.isOpen || !before.onEntry)) {
      // Closed on the page, or this entry was reached by Forward or a reload: nothing is open here.
      history.back();
    }
  }, [isOpen, onEntry, close, navigate, history]);
}
