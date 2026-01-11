"""
Example configuration file for Reddit Pain Point Analyzer.
Copy this to config.py and customize for your needs.
"""

# Subreddits to analyze
SUBREDDITS = [
    'Entrepreneur',
    'SaaS',
    'startups',
    'webdev',
    'productivity',
    'smallbusiness'
]

# Number of posts to analyze per subreddit
POST_LIMIT = 50

# Time filter for posts (hour, day, week, month, year, all)
TIME_FILTER = 'week'

# Pain point keywords to detect
PAIN_POINT_KEYWORDS = [
    'problem',
    'issue',
    'struggle',
    'frustrated',
    'difficult',
    'hard to',
    'can\'t',
    'unable to',
    'need help',
    'how do i',
    'why is',
    'annoying',
    'pain',
    'challenge',
    'obstacle',
    'stuck',
    'broken',
    'doesn\'t work',
    'not working'
]

# Output file name
OUTPUT_FILE = 'pain_points_analysis.json'

# Maximum number of comments to analyze per post
MAX_COMMENTS_PER_POST = 5

# Minimum score threshold for posts (set to 0 to include all)
MIN_POST_SCORE = 0
