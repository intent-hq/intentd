-- The directory member generation a mirrored host member was last written
-- at (the Intent cloud account API's tenant `member_generation`, monorepo
-- cloud accounts design §6.3). A sign-in records its token's generation;
-- the membership reconcile changes or removes a member only with a list at
-- least that new, so a list read before a later sign-in cannot undo it.
-- NULL for members no directory wrote (every desktop member).
ALTER TABLE host_member ADD COLUMN directory_generation INTEGER;
