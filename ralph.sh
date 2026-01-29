#!/bin/bash

# Ralph Wiggum Loop - Autonomous Claude Coding
#
# This script runs Claude Code in headless mode, iterating through
# the implementation plan until all tasks are complete.
#
# Usage: ./ralph.sh [max_iterations]
#
# Prerequisites:
# - Claude Code CLI installed and authenticated
# - SPEC.md and IMPLEMENTATION_PLAN.md in current directory
# - CLAUDE.md with project-specific instructions

set -e

MAX_ITERATIONS=${1:-50}
ITERATION=0
STOP_FILE=".ralph-stop"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# The prompt given to Claude each iteration
PROMPT='You are working on the transcription-streaming demo project.

CRITICAL RULE - ONE TASK ONLY:
You must complete EXACTLY ONE task per iteration. Not two, not three, not "a few small ones" - ONE.
After completing ONE task, STOP and report what you did. The loop will call you again for the next task.

INSTRUCTIONS:
1. Read SPEC.md thoroughly to understand the project requirements
2. Read IMPLEMENTATION_PLAN.md to see all tasks and their status
3. Read CLAUDE.md for project conventions and coding standards
4. Scan the ENTIRE implementation plan from Phase 0 to find the FIRST UNCHECKED task ([ ])
   - Start from the TOP of the file, not from where you left off
   - If Phase 3 has an unchecked task, do NOT skip to Phase 4
   - The first [ ] in the file is your task, regardless of phase
5. Complete ONLY THAT ONE TASK:
   - Write the necessary code
   - Write tests if applicable
   - Verify the code compiles/runs
6. Mark ONLY THAT ONE TASK as complete by changing [ ] to [x]
7. Commit the changes with a descriptive message
8. STOP and report what you completed

STOPPING CRITERIA:
- If ALL tasks in IMPLEMENTATION_PLAN.md are marked [x], output "RALPH_COMPLETE" and stop
- If you encounter a blocking issue you cannot resolve, output "RALPH_BLOCKED: <reason>" and stop
- If the task requires user input or clarification, output "RALPH_NEEDS_INPUT: <question>" and stop

DO NOT:
- Complete multiple tasks in one iteration
- Mark multiple tasks as done
- Bundle "small" or "related" tasks together
- Skip ahead to other tasks
- Mark a task complete if it failed or has blockers

TASK COMPLETION RULES:
- Only mark a task [x] if it FULLY SUCCEEDED with no errors or blockers
- If a test fails, the task is NOT complete - leave it [ ] and output RALPH_BLOCKED
- If you discover a permission issue, infrastructure problem, or external blocker - do NOT mark complete
- "Attempted but failed" is NOT the same as "complete"

Each iteration = ONE task = ONE commit. This keeps context fresh and progress trackable.

Begin by reading the spec and implementation plan, then complete the next single task.'

echo -e "${GREEN}Starting Ralph Wiggum Loop${NC}"
echo "Max iterations: $MAX_ITERATIONS"
echo "Stop file: $STOP_FILE (create this file to stop gracefully)"
echo ""

# Clean up any previous stop file
rm -f "$STOP_FILE"

while [ $ITERATION -lt $MAX_ITERATIONS ]; do
    ITERATION=$((ITERATION + 1))

    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${YELLOW}Iteration $ITERATION of $MAX_ITERATIONS${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo ""

    # Check for stop file
    if [ -f "$STOP_FILE" ]; then
        echo -e "${RED}Stop file detected. Exiting gracefully.${NC}"
        rm -f "$STOP_FILE"
        exit 0
    fi

    # Run Claude in headless mode
    # The -p flag runs in print mode (non-interactive)
    # --dangerously-skip-permissions skips permission prompts (use with caution)
    OUTPUT=$(claude -p "$PROMPT" --dangerously-skip-permissions 2>&1) || true

    echo "$OUTPUT"
    echo ""

    # Check for stopping criteria in output
    if echo "$OUTPUT" | grep -q "RALPH_COMPLETE"; then
        echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        echo -e "${GREEN}All tasks complete! Ralph is done.${NC}"
        echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        exit 0
    fi

    if echo "$OUTPUT" | grep -q "RALPH_BLOCKED"; then
        echo -e "${RED}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        echo -e "${RED}Ralph is blocked. Human intervention needed.${NC}"
        echo "$OUTPUT" | grep "RALPH_BLOCKED"
        echo -e "${RED}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        exit 1
    fi

    if echo "$OUTPUT" | grep -q "RALPH_NEEDS_INPUT"; then
        echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        echo -e "${YELLOW}Ralph needs clarification. Please review:${NC}"
        echo "$OUTPUT" | grep "RALPH_NEEDS_INPUT"
        echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        exit 1
    fi

    # Brief pause between iterations to avoid rate limiting
    sleep 2
done

echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${YELLOW}Max iterations reached. Check progress in IMPLEMENTATION_PLAN.md${NC}"
echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
exit 0
