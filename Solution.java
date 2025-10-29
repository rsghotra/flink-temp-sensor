class Soultion {
	public static int[] removeEven(int[] arr) {
		int m = 0;
		for(int i = 0; i < arr.length; i++) {
			if(arr[i]%2 == 0) m++;
		}

		int[] odds = new int[m];
		int result_index = 0;

		for(int i = 0; i < arr.length; i++) {
			arr[result_index++] = arr[i];
		}

		return odds;
	}

	//merge two sorted lists
	public static ArrayList<Integer> mergeArrays(ArrayList<Integer> nums1, ArrayList<Integer> nums2) {
		ArrayList<Integer> result = new ArrayList<>();

		int p1 = 0;
		int p2 = 0;

		//Traverse both ArrayLists until the end of either aarayList is reached
		while(p1 < nums1.length && p2 < nums.length) {
			if(nums1.get(p1) < nums2.get(p2)) {
				result.add(p1);
				p1++
			} else {
				result.add(p2);
				p2++;
			}
		}

		//if elements remain in num1, add them to the list
		while(p1 < nums1.length) {
			result.add(nums1.get(p1));
			p1++;
		}

		while(p2 < nums2.length) {
			result.add(nums2.get(p2));
			p2++;
		}
	}

	//find if Two Sum exists

	public Static int[] findSum(int[] nums, int k) {
		int left = 0;
		int right = nums.length - 1;

		int[] result = new int[2];

		//Iterate until ponters meet
		while(left < right) {
			int sumVal = nums[left] + nums[right];

			if(sumVal < k) {
				left++;
			}

			else if(sumVal > k) {
				right--;
			}
			else {
				result[0] = nums[left];
				result[1] = nums[right];
				break;
			}
		}

		return result;
	}

	public static int findMinimum(int[] arr) {
		int min = arr[0];

		for(int i = 1; i < arr.length; i++) {
			if(arr[i] < min) {
				min = arr[i];
			}
		}
		return min;
	}


	//first non repeating integer

	public static int findFirstUnique(int[] nums) {
		for(int p1 = 0; p1 < nums.length; p1++) {
			int p2 = 0;

			while(p2  < nums.length) {
				if(p1 != p2 && nums[p1] == nums[p2]) {
					break;
				}
				p2++;
			}
		}
	}

	public static int findMaxSumSubArray(int[] nums) {
		if (nums.length < 1) {
			return 0;
		}

		int currMax = nums[0];
		int globalMax = nums[0];

		int lengthArray = nums.length;

		for(int i = 1; i < lengthArray; i++) {
			if(currMax < 0) {
				currMax = nums[i];
			} else {
				currMax += nums[i];
			}

			if (globalMax < currMax) {
				globalMax = currMax;
			}
		}

		public int[] twoSum(int[] nums, int target) {
			Map<Integer, Integer> m = new HashMap<>();

			for(int i = 0; i < nums.length; i++) {
				int need = target - nums[i];
				if(m.contains(need) return new int[] {m.get(need), i});
				m.puts(nums[i], i);
			}

			throw new IllegalArgumentException("No Soultion");
		}

		public int majorityElement(int[] nums) {
			int count = 0; int candidate = 0;

			for(int n : nums) {
				if(count == 0) candidate = n;
				count += (n == candidate? 1: -1);
			}
			return candidate;
		}

		public int numJewelInStone(String J, String S) {
			boolean[] isJ = new boolean[128];
			for (char c: J.toCharArray()) isJ[c] = true;
			int cnt = 0;
			for (char c: S.toCharArray()) if (isJ[c]) cnt++;
			return cnt;
		}

		public ListNode reverseList(ListNode head) {
			ListNode prev = null, curr = head;

			while(cur != null) {
				ListNode next = curr.next;
				curr.next = prev;
				prev = curr;
				curr = next;
			}

			return prev;
		}

		public boolean isPalindrome(ListNode head) {
			if (head == null) return true;

			ListNode slow = head, fast = head;

			while(fast != null && fast.next != null) {
				slow = slow.next;
				fast = fast.next.next;
			}

			//revese the second half;
			ListNoode prev = null;

			while(slow != null) {
				ListNode next = slow.next;
				slow.next = prev;
				prev = slow;
				slow = next;
			}

			//compare;

			ListNode p1 = head, p2 = prev;
			while(p2 != null) {
				if (p1.val != p2.val) return false;
				p1 = p1.next;
				p2 = p2.next;
			}

			return true;
		}

		public int binarySearch(int[] a, int target) {
			int l = 0; r = a.length -1 ;
			while(l <= r) {
				int mid = l + (r-l)/2;
				if (a[mid] == target) return mid;
				else if(a[mid] < target) l = mid + 1;
				else r = mid - 1;
			}
			return -1;
		}
	}

};


class LinkedList<T> {
	public class Node {
		public T data;
		public Node nextNode;
	}

	public Node headNode;
	public int size;

	public LinkedList() {
		headNode = null;
		size = 0;
	}

	public boolean isEmpty() {
		if(headNode == null) return true;
		return false;
	}

	public void insertAtHead(T data) {
		Node newNode = new Node();
		newNode.data = data;
		newNode.nextNode = headNode;
		headNode = newNode;
		size++;
	}

	publid void insertAtEnd(T data) {
		Node newNode = new Node();
		newNode.data = data;
		

		if(isEmpty()) {
			insertAtHead(data);
			return;
		}		
		Node last = headNode;

		while(last.nextNode != null) {
			last = last.nextNode;
		}

		last.nextNode = newNode;
		size++;
	}

}






























}
